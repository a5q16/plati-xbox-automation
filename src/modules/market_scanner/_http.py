"""
src/modules/market_scanner/_http.py
===================================
Shared async HTTP helper with rate limiting, semaphore concurrency control,
and exponential backoff retry for Microsoft Store & Digiseller public APIs.
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Any, Optional

import httpx
from loguru import logger

RETRYABLE_STATUS_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})


class RateLimitedHttpClient:
    """
    Wraps an ``httpx.AsyncClient`` with concurrency limits, minimum inter-request
    spacing, and exponential backoff on transient HTTP / network failures.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        max_concurrency: int = 4,
        min_delay_s: float = 0.2,
        max_retries: int = 3,
        base_backoff_s: float = 0.5,
        timeout_s: float = 20.0,
    ) -> None:
        self._client = client
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._rate_lock = asyncio.Lock()
        self._min_delay_s = max(0.0, min_delay_s)
        self._last_request_ts: float = 0.0
        self._max_retries = max(0, max_retries)
        self._base_backoff_s = max(0.0, base_backoff_s)
        self._timeout_s = timeout_s

    async def _throttle(self) -> None:
        """Enforce minimum spacing between outbound requests across tasks."""
        if self._min_delay_s <= 0:
            return
        async with self._rate_lock:
            now = time.monotonic()
            elapsed = now - self._last_request_ts
            if elapsed < self._min_delay_s:
                await asyncio.sleep(self._min_delay_s - elapsed)
            self._last_request_ts = time.monotonic()

    def _compute_delay(self, attempt: int, response: Optional[httpx.Response] = None) -> float:
        """Return retry delay honoring Retry-After when present."""
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after is not None:
                try:
                    return max(0.0, min(float(retry_after), 30.0))
                except ValueError:
                    pass
        jitter = random.uniform(0.0, 0.25 * self._base_backoff_s)
        return self._base_backoff_s * (2**attempt) + jitter

    async def get(
        self,
        url: str,
        *,
        params: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
        timeout_s: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> httpx.Response:
        """Execute GET with concurrency bound, rate limiting, and retry/backoff."""
        return await self._request(
            "GET",
            url,
            params=params,
            headers=headers,
            timeout_s=timeout_s,
            max_retries=max_retries,
        )

    async def post(
        self,
        url: str,
        *,
        params: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
        json: Optional[Any] = None,
        timeout_s: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> httpx.Response:
        """Execute POST with concurrency bound, rate limiting, and retry/backoff."""
        return await self._request(
            "POST",
            url,
            params=params,
            headers=headers,
            json=json,
            timeout_s=timeout_s,
            max_retries=max_retries,
        )

    async def _request(
        self,
        method: str,
        url: str,
        *,
        params: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
        json: Optional[Any] = None,
        timeout_s: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> httpx.Response:
        """Execute HTTP request with concurrency bound, rate limiting, and retry/backoff."""
        last_exc: Optional[Exception] = None
        effective_timeout = self._timeout_s if timeout_s is None else float(timeout_s)
        effective_retries = self._max_retries if max_retries is None else max(0, int(max_retries))

        for attempt in range(effective_retries + 1):
            async with self._semaphore:
                await self._throttle()
                try:
                    response = await self._client.request(
                        method,
                        url,
                        params=params,
                        headers=headers,
                        json=json,
                        timeout=effective_timeout,
                    )
                except httpx.RequestError as exc:
                    last_exc = exc
                    if attempt >= effective_retries:
                        raise
                    delay = self._compute_delay(attempt)
                    logger.warning(
                        "HTTP {method} error on {url} (attempt {attempt}/{total}): {err}; retrying in {delay:.2f}s",
                        method=method,
                        url=url,
                        attempt=attempt + 1,
                        total=effective_retries + 1,
                        err=str(exc),
                        delay=delay,
                    )
                    await asyncio.sleep(delay)
                    continue

            if response.status_code in RETRYABLE_STATUS_CODES:
                if attempt >= effective_retries:
                    response.raise_for_status()
                delay = self._compute_delay(attempt, response)
                logger.warning(
                    "Retryable HTTP {status} on {url} (attempt {attempt}/{total}); retrying in {delay:.2f}s",
                    status=response.status_code,
                    url=url,
                    attempt=attempt + 1,
                    total=effective_retries + 1,
                    delay=delay,
                )
                await asyncio.sleep(delay)
                continue

            response.raise_for_status()
            return response

        # Defensive fallback — loop either returns or raises above
        assert last_exc is not None
        raise last_exc
