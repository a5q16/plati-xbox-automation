"""
src/modules/digiseller_client/auth.py
=====================================
Thread/task-safe async Digiseller API token cache (CONTRACTS.md §4.2).

Token lifetime: 900 seconds (15 minutes).
Refreshed 60 seconds before expiry to prevent mid-request token expiration.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from typing import Optional

import httpx
from loguru import logger

from src.core.exceptions import DigisellerAPIError

DIGISELLER_API_BASE = "https://api.digiseller.ru"
TOKEN_TTL_SECONDS = 900
REFRESH_MARGIN_SECONDS = 60


class DigisellerAuth:
    """Async cached Digiseller API v1 token provider."""

    def __init__(
        self,
        seller_id: int,
        api_key: str,
        *,
        ttl_seconds: int = TOKEN_TTL_SECONDS,
        refresh_margin_seconds: int = REFRESH_MARGIN_SECONDS,
        base_url: str = DIGISELLER_API_BASE,
    ) -> None:
        self._seller_id = int(seller_id)
        self._api_key = api_key
        self._ttl_seconds = ttl_seconds
        self._refresh_margin_seconds = refresh_margin_seconds
        self._base_url = base_url.rstrip("/")

        self._lock = asyncio.Lock()
        self._token: Optional[str] = None
        self._expires_at: float = 0.0

    @property
    def seller_id(self) -> int:
        return self._seller_id

    @property
    def is_configured(self) -> bool:
        return self._seller_id > 0 and bool(self._api_key)

    @staticmethod
    def build_signature(api_key: str, timestamp: int) -> str:
        """Compute Digiseller SHA-256 auth signature: sha256(api_key + str(timestamp))."""
        raw = f"{api_key}{timestamp}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def build_sales_signature(
        self,
        *,
        product_ids: Optional[list[int]],
        date_start: str,
        date_finish: str,
        returned: int,
        page: int,
        rows: int,
    ) -> str:
        """Compute Digiseller SHA-256 signature for /api/seller-sells/v2."""
        ids_str = "".join(str(pid) for pid in (product_ids or []))
        raw = (
            f"{self._seller_id}{ids_str}{date_start}{date_finish}"
            f"{returned}{page}{rows}{self._api_key}"
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def invalidate(self) -> None:
        """Clear cached token so the next request forces a refresh."""
        self._token = None
        self._expires_at = 0.0

    def _is_token_valid(self, now: float) -> bool:
        return self._token is not None and now < (self._expires_at - self._refresh_margin_seconds)

    async def get_token(self, http: httpx.AsyncClient) -> str:
        """
        Return a valid Digiseller API token, refreshing via POST /api/apilogin
        when missing or within 60 seconds of expiry.
        """
        now = time.monotonic()
        if self._is_token_valid(now) and self._token is not None:
            return self._token

        async with self._lock:
            now = time.monotonic()
            if self._is_token_valid(now) and self._token is not None:
                return self._token

            if not self.is_configured:
                raise DigisellerAPIError(-1, "Digiseller seller_id/api_key are not configured")

            timestamp = int(time.time())
            sign = self.build_signature(self._api_key, timestamp)
            url = f"{self._base_url}/api/apilogin"
            payload = {
                "seller_id": self._seller_id,
                "timestamp": timestamp,
                "sign": sign,
            }

            try:
                response = await http.post(
                    url,
                    json=payload,
                    headers={"Accept": "application/json", "Content-Type": "application/json"},
                )
            except httpx.HTTPError as exc:
                raise DigisellerAPIError(-1, f"Digiseller apilogin request failed: {exc}") from exc

            if response.status_code >= 400:
                raise DigisellerAPIError(
                    response.status_code,
                    f"Digiseller apilogin HTTP {response.status_code}: {response.text[:300]}",
                )

            try:
                data = response.json()
            except ValueError as exc:
                raise DigisellerAPIError(-1, "Invalid JSON in Digiseller apilogin response") from exc

            retval = data.get("retval")
            if retval not in (0, "0", None):
                desc = str(data.get("desc") or data.get("retdesc") or "apilogin failed")
                code = int(retval) if str(retval).lstrip("-").isdigit() else -1
                raise DigisellerAPIError(code, desc)

            token = str(data.get("token") or "").strip()
            if not token:
                raise DigisellerAPIError(-1, "Missing token in Digiseller apilogin response")

            self._token = token
            self._expires_at = time.monotonic() + self._ttl_seconds
            logger.debug(
                "Refreshed Digiseller API token for seller_id={} (ttl={}s)",
                self._seller_id,
                self._ttl_seconds,
            )
            return token
