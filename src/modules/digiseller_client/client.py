"""
src/modules/digiseller_client/client.py
=======================================
Async Digiseller Seller API v1 client (CONTRACTS.md §4).

Enforces ``settings.DRY_RUN`` on every mutating method and honors ``PANIC_STOP``
while explicitly allowing ``set_product_active(..., is_active=False)`` so
emergency listing pauses always execute.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
import contextvars
import inspect
import re
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import PurePosixPath
from typing import Any, Awaitable, Callable, Iterator, Optional, Sequence
from urllib.parse import urlparse

import httpx
from loguru import logger

from src.core.config import settings
from src.core.exceptions import (
    DigisellerAPIError,
    DigisellerPaymentUnverifiedError,
    PanicStopError,
)
from src.core.schemas import DigisellerProduct
from src.modules.digiseller_client.auth import DIGISELLER_API_BASE, DigisellerAuth

_TWO_DP = Decimal("0.01")
_MSK_TZ = timezone(timedelta(hours=3))
DIGISELLER_UNIQUE_CODE_RE = re.compile(r"^[A-F0-9]{16}$")
_VALID_PAID_UNIQUE_CODE_STATES = frozenset({1, 2, 3, 5})
_CONFIRMED_OR_DELIVERED_UNIQUE_CODE_STATES = frozenset({2, 3})
CATALOGUER_GAMES_ROOT_ID = 33177
DEFAULT_XBOX_PLATFORM_ATTR = (37799, 80935)
DEFAULT_KEYS_TYPE_ATTR = (37800, 80939)
_QUEUE_LIMIT_BACKOFF_SECONDS: tuple[float, ...] = (3.0, 6.0, 10.0, 15.0)
ASYNC_QUEUE_MIN_INTERVAL_SECONDS: float = 1.0
SALES_FINISH_BUFFER_HOURS: int = 1
DEFAULT_SALES_LOOKBACK_HOURS: int = 24
# Verified against official Digiseller Seller API docs (api_goods.asp & api_content.asp):
#   - POST /api/product/edit/V2/status only supports new_status in {"enabled", "disabled"}.
#   - /api/product/content/delete only deletes inner text/file content items, NOT products.
#   - GET /api/products/{id}/data, POST /api/products/list2, and POST /api/seller-goods
#     do NOT expose per-product page views count (cnt_views / views).
SUPPORTS_REMOTE_PRODUCT_DELETE: bool = False
SUPPORTS_LIVE_PRODUCT_VIEWS: bool = False

_active_write_deadline_mono: contextvars.ContextVar[Optional[float]] = contextvars.ContextVar(
    "_active_write_deadline_mono", default=None
)


def _queue_monotonic() -> float:
    """Return monotonic wall-clock seconds for Digiseller async queue pacing."""
    return time.monotonic()


@contextmanager
def digiseller_write_budget(budget_seconds: Optional[float]) -> Iterator[Optional[float]]:
    """Bind a monotonic wall-clock deadline for Digiseller queue-limit retries."""
    if budget_seconds is None or budget_seconds <= 0:
        yield None
        return
    deadline = _queue_monotonic() + float(budget_seconds)
    token = _active_write_deadline_mono.set(deadline)
    try:
        yield deadline
    finally:
        _active_write_deadline_mono.reset(token)


def extract_product_views(payload: Any) -> Optional[int]:
    """
    Extract per-product views count when present in a Digiseller payload or test double.

    Note: Live Digiseller Seller API endpoints (``GET /api/products/{id}/data``,
    ``POST /api/products/list2``, ``POST /api/seller-goods``) do NOT expose per-product
    page views, so this returns ``None`` on live payloads unless views are present.
    """
    if payload is None:
        return None
    if hasattr(payload, "views_count"):
        raw_attr = getattr(payload, "views_count", None)
        if raw_attr is not None:
            try:
                val = int(raw_attr)
                return val if val >= 0 else None
            except (TypeError, ValueError):
                return None
    if not isinstance(payload, dict):
        return None
    prod = payload.get("product") if isinstance(payload.get("product"), dict) else payload
    stats = prod.get("statistics") if isinstance(prod.get("statistics"), dict) else {}
    for raw in (
        stats.get("views"),
        stats.get("cnt_views"),
        prod.get("cnt_views"),
        prod.get("views_count"),
        prod.get("views"),
        payload.get("cnt_views"),
        payload.get("views_count"),
        payload.get("views"),
    ):
        if raw is not None and not isinstance(raw, (dict, list, bool)):
            try:
                val = int(float(str(raw).strip()))
                if val >= 0:
                    return val
            except (TypeError, ValueError):
                continue
    return None


def format_digiseller_msk_window(
    *,
    date_start: Optional[datetime] = None,
    date_finish: Optional[datetime] = None,
    now: Optional[datetime] = None,
    lookback_hours: int = DEFAULT_SALES_LOOKBACK_HOURS,
    finish_buffer_hours: int = SALES_FINISH_BUFFER_HOURS,
) -> tuple[str, str]:
    """
    Format ``(date_start_str, date_finish_str)`` strictly in Moscow Time (``MSK``, ``UTC+3``)
    for ``POST /api/seller-sells/v2``.

    When ``date_finish`` is omitted, applies ``now_msk + timedelta(hours=finish_buffer_hours)``
    (+1h safety buffer) so brand-new sales paid seconds ago in MSK are never excluded by
    UTC/MSK offsets or minor server clock drift.
    """
    if now is not None:
        ref_utc = (
            now.replace(tzinfo=timezone.utc)
            if now.tzinfo is None
            else now.astimezone(timezone.utc)
        )
    else:
        ref_utc = datetime.now(timezone.utc)
    now_msk = ref_utc.astimezone(_MSK_TZ)

    if date_start is not None:
        start_dt = (
            date_start.replace(tzinfo=timezone.utc)
            if date_start.tzinfo is None
            else date_start
        )
        start_msk = start_dt.astimezone(_MSK_TZ)
    else:
        start_msk = now_msk - timedelta(hours=max(1, int(lookback_hours)))

    if date_finish is not None:
        finish_dt = (
            date_finish.replace(tzinfo=timezone.utc)
            if date_finish.tzinfo is None
            else date_finish
        )
        finish_msk = finish_dt.astimezone(_MSK_TZ)
    else:
        finish_msk = now_msk + timedelta(hours=max(0, int(finish_buffer_hours)))

    return (
        start_msk.strftime("%Y-%m-%d %H:%M:%S"),
        finish_msk.strftime("%Y-%m-%d %H:%M:%S"),
    )


def _is_digiseller_queue_limit_error(exc: Exception) -> bool:
    """Return True when Digiseller returns HTTP 400 async task queue saturation."""
    if not isinstance(exc, DigisellerAPIError) or exc.code != 400:
        return False
    msg = str(exc or "").lower()
    return (
        "limit of tasks in the queue" in msg
        or "maximum number of tasks in the queue" in msg
    )


def _localized_names(raw_name: Any) -> list[tuple[str, str]]:
    """Extract ``(locale_lower, value_text)`` pairs from Digiseller localized lists."""
    if isinstance(raw_name, str) and raw_name.strip():
        return [("", raw_name.strip())]
    if not isinstance(raw_name, list):
        return []
    pairs: list[tuple[str, str]] = []
    for entry in raw_name:
        if isinstance(entry, dict):
            loc = str(entry.get("locale") or "").strip().lower()
            val = str(entry.get("value") or "").strip()
            if val:
                pairs.append((loc, val))
        elif isinstance(entry, str) and entry.strip():
            pairs.append(("", entry.strip()))
    return pairs


def _preferred_en_name(raw_name: Any) -> str:
    pairs = _localized_names(raw_name)
    for loc, val in pairs:
        if loc == "en-us":
            return val
    for loc, val in pairs:
        if loc.startswith("en"):
            return val
    return pairs[0][1] if pairs else ""


def _pick_cataloguer_value_id(
    values: Any,
    exact_candidates: Sequence[str],
    fallback_substrings: Sequence[str] = (),
    forbidden_substrings: Sequence[str] = (),
) -> Optional[int]:
    if not isinstance(values, list):
        return None
    normalized_rows: list[tuple[int, list[str]]] = []
    for item in values:
        if not isinstance(item, dict):
            continue
        vid = _to_int(item.get("attribute_value_id") or item.get("id"), default=0)
        if vid <= 0:
            continue
        labels = [val.strip().lower() for _, val in _localized_names(item.get("name")) if val.strip()]
        if labels:
            normalized_rows.append((vid, labels))

    for target in exact_candidates:
        t_low = target.lower()
        for vid, labels in normalized_rows:
            if any(lbl == t_low for lbl in labels):
                if not any(f in lbl for lbl in labels for f in forbidden_substrings):
                    return vid

    for sub in fallback_substrings:
        s_low = sub.lower()
        for vid, labels in normalized_rows:
            if any(s_low in lbl for lbl in labels):
                if not any(f in lbl for lbl in labels for f in forbidden_substrings):
                    return vid
    return None


def _normalize_cataloguer_attributes(
    cataloguer_attributes: Optional[Sequence[dict[str, int]]],
) -> list[dict[str, int]]:
    return [
        {
            "attribute_id": int(a["attribute_id"]),
            "attribute_value_id": int(a["attribute_value_id"]),
        }
        for a in (cataloguer_attributes or ())
        if isinstance(a, dict)
        and a.get("attribute_id") is not None
        and a.get("attribute_value_id") is not None
        and int(a["attribute_id"]) > 0
        and int(a["attribute_value_id"]) > 0
    ]


def select_xbox_key_cataloguer_attributes(
    schema: Sequence[dict[str, Any]],
    *,
    edition: Optional[str] = None,
) -> list[dict[str, int]]:
    """
    Pick ``Platform=Xbox``, ``Content type=Keys``, and optional matching ``Edition``
    ``{attribute_id, attribute_value_id}`` pairs from a Digiseller cataloguer attribute schema.
    """
    if not schema:
        return []

    selected: list[dict[str, int]] = []
    seen_pairs: set[tuple[int, int]] = set()
    clean_edition = re.sub(r"\bedition\b", "", (edition or ""), flags=re.IGNORECASE).strip().lower()

    def _add(aid: int, vid: Optional[int]) -> None:
        if aid > 0 and vid is not None and vid > 0 and (aid, vid) not in seen_pairs:
            seen_pairs.add((aid, vid))
            selected.append({"attribute_id": aid, "attribute_value_id": vid})

    for attr in schema:
        if not isinstance(attr, dict):
            continue
        aid = _to_int(attr.get("attribute_id") or attr.get("id"), default=0)
        if aid <= 0:
            continue
        attr_labels = [val.lower() for _, val in _localized_names(attr.get("name"))]
        joined = " | ".join(attr_labels)
        values = attr.get("values") or attr.get("attribute_values") or []

        if any(tok in joined for tok in ("platform", "платформ")):
            vid = _pick_cataloguer_value_id(
                values,
                exact_candidates=("xbox", "xbox series x|s", "xbox one"),
                fallback_substrings=("xbox",),
                forbidden_substrings=("game pass",),
            )
            _add(aid, vid)
        elif any(tok in joined for tok in ("content type", "тип товара", "тип контента", "content")):
            vid = _pick_cataloguer_value_id(
                values,
                exact_candidates=("keys", "key", "ключи", "ключ"),
                fallback_substrings=("xbox code", "key", "код"),
                forbidden_substrings=("account", "аккаунт", "activation", "активац", "service", "услуг"),
            )
            _add(aid, vid)
        elif clean_edition and clean_edition != "standard" and any(
            tok in joined for tok in ("edition", "издан")
        ):
            vid = _pick_cataloguer_value_id(
                values,
                exact_candidates=(clean_edition, f"{clean_edition} edition"),
                fallback_substrings=(clean_edition,),
                forbidden_substrings=("dlc", "upgrade", "pass"),
            )
            _add(aid, vid)
        elif clean_edition == "standard" and any(tok in joined for tok in ("edition", "издан")):
            vid = _pick_cataloguer_value_id(
                values,
                exact_candidates=("standard", "standard edition", "стандарт"),
                fallback_substrings=(),
                forbidden_substrings=("dlc",),
            )
            _add(aid, vid)

    return selected


def is_real_digiseller_unique_code(unique_code: Optional[str]) -> bool:
    """Return True if ``unique_code`` is a real 16-char uppercase hex Digiseller code."""
    cleaned = (unique_code or "").strip().upper()
    return bool(DIGISELLER_UNIQUE_CODE_RE.fullmatch(cleaned))


def is_unique_code_delivery_confirmed(verify_data: dict[str, Any]) -> bool:
    """Return True if Digiseller's ``unique_code_state`` already shows delivered/confirmed (state 2 or 3)."""
    ucs = verify_data.get("unique_code_state")
    if isinstance(ucs, dict):
        state = _to_int(ucs.get("state"), default=0)
        if state in _CONFIRMED_OR_DELIVERED_UNIQUE_CODE_STATES:
            return True
        if str(ucs.get("date_delivery") or "").strip():
            return True
    return False


def _normalize_delivery_address(
    raw_url: str,
    *,
    context: str = "configure_delivery_form",
) -> str:
    """Ensure delivery form / verify_url address is clean and starts strictly with http:// or https://."""
    cleaned = (raw_url or "").strip().strip("'\"")
    if not cleaned:
        raise DigisellerAPIError(
            -1, f"{context}: delivery address URL must not be empty."
        )
    if not cleaned.lower().startswith(("http://", "https://")):
        if "://" in cleaned or any(ch.isspace() for ch in cleaned):
            raise DigisellerAPIError(
                -1,
                f"{context}: address must start with http:// or https:// (got {cleaned!r}).",
            )
        cleaned = f"https://{cleaned.lstrip('/')}"
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise DigisellerAPIError(
            -1,
            f"{context}: invalid HTTP(S) delivery address {cleaned!r}.",
        )
    return cleaned


def build_redeem_verify_url(raw_base_or_url: Optional[str]) -> Optional[str]:
    """Build a normalized ``https://.../redeem`` URL for Digiseller ``verify_code.verify_url``."""
    cleaned = (raw_base_or_url or "").strip().strip("'\"").rstrip("/")
    if not cleaned:
        return None
    normalized = _normalize_delivery_address(cleaned, context="create_uniquefixed_product")
    parsed = urlparse(normalized)
    if parsed.path.rstrip("/").lower().endswith("/redeem"):
        return normalized.rstrip("/")
    return f"{normalized.rstrip('/')}/redeem"


def _first_not_none(*values: Any) -> Any:
    for val in values:
        if val is not None:
            return val
    return None


def _to_decimal_2dp(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value).replace(",", ".").strip()).quantize(_TWO_DP, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None


def _to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(float(str(value).strip()))
    except (ValueError, TypeError):
        return default


def _format_digiseller_errors(errors: Any) -> list[str]:
    """Format Digiseller ``errors`` list entries (``code`` + localized ``message``)."""
    if not errors:
        return []
    if not isinstance(errors, list):
        return [str(errors)]

    formatted: list[str] = []
    for err in errors:
        if isinstance(err, dict):
            code = str(err.get("code") or "").strip()
            raw_msg = err.get("message")
            msg_text = ""
            if isinstance(raw_msg, list):
                by_loc = {
                    str(item.get("locale") or "").lower(): str(item.get("value") or "").strip()
                    for item in raw_msg
                    if isinstance(item, dict) and item.get("value")
                }
                msg_text = by_loc.get("en-us") or by_loc.get("ru-ru") or next(iter(by_loc.values()), "")
            elif raw_msg:
                msg_text = str(raw_msg).strip()
            if code and msg_text:
                formatted.append(f"{code}: {msg_text}")
            elif code or msg_text:
                formatted.append(code or msg_text)
            else:
                formatted.append(str(err))
        else:
            formatted.append(str(err))
    return [item for item in formatted if item]


def _extract_error_message(data: dict[str, Any]) -> str:
    msg = str(data.get("retdesc") or data.get("desc") or data.get("message") or "").strip()
    err_items = _format_digiseller_errors(data.get("errors"))
    if msg and err_items:
        return f"{msg} [{'; '.join(err_items)}]"
    if err_items:
        return "; ".join(err_items)
    if msg:
        return msg
    return "Digiseller API error"


def _extract_option_id(data: Any) -> int:
    if not isinstance(data, dict):
        return 0
    content = data.get("content") if isinstance(data.get("content"), dict) else {}
    return _to_int(
        _first_not_none(
            content.get("option_id"),
            content.get("parameter_id"),
            content.get("id"),
            data.get("option_id"),
            data.get("parameter_id"),
        ),
        default=0,
    )


def _extract_list_payload(data: Any, *keys: str) -> list[dict[str, Any]]:
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if not isinstance(data, dict):
        return []
    for key in keys:
        val = data.get(key)
        if isinstance(val, list):
            return [item for item in val if isinstance(item, dict)]
        if isinstance(val, dict):
            for nested_key in keys:
                nested = val.get(nested_key)
                if isinstance(nested, list):
                    return [item for item in nested if isinstance(item, dict)]
    return []


class DigisellerClient:
    """Async client for verified Digiseller v1 Seller API endpoints."""

    SUPPORTS_REMOTE_PRODUCT_DELETE: bool = SUPPORTS_REMOTE_PRODUCT_DELETE
    SUPPORTS_LIVE_PRODUCT_VIEWS: bool = SUPPORTS_LIVE_PRODUCT_VIEWS

    def __init__(
        self,
        auth: DigisellerAuth,
        http: httpx.AsyncClient,
        *,
        panic_checker: Optional[Callable[[], Any]] = None,
        base_url: str = DIGISELLER_API_BASE,
        min_queue_interval_seconds: float = ASYNC_QUEUE_MIN_INTERVAL_SECONDS,
    ) -> None:
        self._auth = auth
        self._http = http
        self._panic_checker = panic_checker
        self._base_url = base_url.rstrip("/")
        self.last_confirm_error: Optional[str] = None
        self._async_queue_lock = asyncio.Lock()
        self._last_queue_write_mono: float = 0.0
        self._min_queue_interval_s: float = max(0.0, float(min_queue_interval_seconds))

    @property
    def auth(self) -> DigisellerAuth:
        return self._auth

    async def _ensure_not_panic_stopped(self) -> None:
        if self._panic_checker is None:
            return
        stopped = self._panic_checker()
        if inspect.isawaitable(stopped):
            stopped = await stopped
        if stopped:
            raise PanicStopError("PANIC_STOP is active; Digiseller write operation blocked.")

    def _is_dry_run(self, action: str, payload: Any) -> bool:
        if not settings.DRY_RUN:
            return False
        logger.info("[DRY_RUN] Blocked Digiseller write {}: {}", action, payload)
        return True

    def _parse_and_validate_json(
        self,
        response: httpx.Response,
        *,
        context: str,
        allow_non_json_ok: bool = False,
    ) -> Any:
        if response.status_code >= 400:
            err_detail = response.text[:500]
            try:
                err_json = response.json()
            except ValueError:
                err_json = None
            if isinstance(err_json, dict) and (
                err_json.get("errors") or err_json.get("retdesc") or err_json.get("desc")
            ):
                err_detail = _extract_error_message(err_json)
            raise DigisellerAPIError(
                response.status_code,
                f"{context}: HTTP {response.status_code} - {err_detail}",
            )
        try:
            data = response.json()
        except ValueError as exc:
            if allow_non_json_ok and 200 <= response.status_code < 300:
                raw_text = (response.text or "").strip()
                if not raw_text:
                    return {"retval": 0, "raw_text": ""}
                xml_match = re.search(
                    r"<retval>\s*(-?\d+)\s*</retval>",
                    raw_text,
                    re.IGNORECASE,
                )
                if xml_match is not None:
                    code = int(xml_match.group(1))
                    if code == 0:
                        return {"retval": 0, "raw_text": raw_text}
                    desc_match = re.search(
                        r"<(?:retdesc|desc)>(.*?)</(?:retdesc|desc)>",
                        raw_text,
                        re.IGNORECASE | re.DOTALL,
                    )
                    desc = desc_match.group(1).strip() if desc_match else f"retval={code}"
                    raise DigisellerAPIError(code, f"{context}: {desc}") from exc
                if re.search(
                    r"<!doctype\s+html|<html\b|<head\b|<body\b|<title\b",
                    raw_text,
                    re.IGNORECASE,
                ):
                    raise DigisellerAPIError(
                        -1,
                        f"{context}: invalid HTML error response: {raw_text[:200]}",
                    ) from exc
                if len(raw_text) <= 120 and "error" not in raw_text.lower():
                    return {"retval": 0, "raw_text": raw_text}
            raise DigisellerAPIError(-1, f"{context}: invalid JSON response") from exc

        if isinstance(data, dict):
            retval = data.get("retval")
            errors = data.get("errors")
            has_errors = isinstance(errors, list) and len(errors) > 0 or bool(
                errors and not isinstance(errors, list)
            )
            if (retval is not None and str(retval) != "0") or has_errors:
                code = int(retval) if retval is not None and str(retval).lstrip("-").isdigit() else -1
                raise DigisellerAPIError(code, f"{context}: {_extract_error_message(data)}")
        return data

    async def _request(
        self,
        method: str,
        path: str,
        *,
        requires_auth: bool = True,
        params: Optional[dict[str, Any]] = None,
        json_body: Any = None,
        files: Any = None,
        context: str = "",
        allow_non_json_ok: bool = False,
    ) -> Any:
        url = f"{self._base_url}{path}"
        query: dict[str, Any] = dict(params or {})
        if requires_auth:
            query["token"] = await self._auth.get_token(http=self._http)

        headers = {"Accept": "application/json"}
        if files is None and json_body is not None:
            headers["Content-Type"] = "application/json"

        try:
            response = await self._http.request(
                method,
                url,
                params=query,
                json=json_body,
                files=files,
                headers=headers,
            )
        except httpx.HTTPError as exc:
            raise DigisellerAPIError(-1, f"{context or path}: HTTP request failed: {exc}") from exc

        return self._parse_and_validate_json(
            response,
            context=context or path,
            allow_non_json_ok=allow_non_json_ok,
        )

    # ------------------------------------------------------------------ #
    #  Product Creation & Configuration (Mutating)                         #
    # ------------------------------------------------------------------ #

    async def create_uniquefixed_product(
        self,
        name: str,
        price_usd: Decimal,
        category_id: int,
        description: str,
        *,
        subcategory_id: Optional[int] = None,
        cataloguer_attributes: Optional[Sequence[dict[str, int]]] = None,
        image_url: Optional[str] = None,
        name_ru: Optional[str] = None,
        description_ru: Optional[str] = None,
        partner_commission_pct: float = 1.0,
        enabled: bool = True,
        auto_verify: bool = True,
        verify_url: Optional[str] = None,
    ) -> int:
        """
        Create a 'uniquefixed' product in USD with DigisellerCode content and
        automatic unique_code verification configured via ``verify_code``.
        POST /api/product/create/uniquefixed
        """
        await self._ensure_not_panic_stopped()

        category_entry: dict[str, Any] = {"owner": 1, "category_id": category_id}
        if subcategory_id is not None and int(subcategory_id) > 0:
            category_entry["cataloguer_category_id"] = int(subcategory_id)
        clean_cat_attrs = _normalize_cataloguer_attributes(cataloguer_attributes)
        if clean_cat_attrs:
            category_entry["cataloguer_attributes"] = clean_cat_attrs

        price_val = Decimal(str(price_usd)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)
        payload: dict[str, Any] = {
            "content_type": "DigisellerCode",
            "categories": [category_entry],
            "name": [
                {"locale": "en-US", "value": name},
                {"locale": "ru-RU", "value": name_ru or name},
            ],
            "description": [
                {"locale": "en-US", "value": description},
                {"locale": "ru-RU", "value": description_ru or description},
            ],
            "price": {
                "price": float(price_val),
                "currency": "USD",
            },
            "comission_partner": partner_commission_pct,
            "enabled": enabled,
        }

        raw_verify_source = (
            verify_url
            if verify_url is not None
            else getattr(settings, "PORTAL_BASE_URL", "")
        )
        resolved_verify_url = build_redeem_verify_url(raw_verify_source)
        if auto_verify and resolved_verify_url:
            payload["verify_code"] = {
                "auto_verify": True,
                "verify_url": resolved_verify_url,
            }
        elif not auto_verify:
            payload["verify_code"] = {"auto_verify": False}

        if self._is_dry_run("create_uniquefixed_product", {**payload, "image_url": image_url}):
            return 0

        data = await self._request(
            "POST",
            "/api/product/create/uniquefixed",
            json_body=payload,
            context="create_uniquefixed_product",
        )
        content = data.get("content") if isinstance(data, dict) else None
        raw_id = (
            content.get("product_id")
            if isinstance(content, dict) and content.get("product_id") is not None
            else (data.get("product_id") if isinstance(data, dict) else None)
        )
        product_id = _to_int(raw_id, default=0)
        if product_id <= 0:
            raise DigisellerAPIError(-1, "create_uniquefixed_product: missing product_id in response")
        return product_id

    async def configure_delivery_form(
        self,
        product_id: int,
        redirect_url: str,
        *,
        auto_redirect: bool = True,
    ) -> None:
        """
        Configure buyer delivery form on purchase.
        POST /api/product/content/update/form (requires product_id, address, method, encoding, options, answer).
        """
        del auto_redirect
        await self._ensure_not_panic_stopped()
        clean_address = _normalize_delivery_address(redirect_url)

        payload = {
            "product_id": int(product_id),
            "address": clean_address,
            "method": "JSON",
            "encoding": "UTF8",
            "options": True,
            "answer": False,
        }
        if self._is_dry_run("configure_delivery_form", payload):
            return None

        await self._request(
            "POST",
            "/api/product/content/update/form",
            json_body=payload,
            context="configure_delivery_form",
            allow_non_json_ok=True,
        )

    async def get_product_options(self, product_id: int) -> list[dict[str, Any]]:
        """GET /api/products/options/list/{product_id}"""
        data = await self._request(
            "GET",
            f"/api/products/options/list/{int(product_id)}",
            context="get_product_options",
        )
        return _extract_list_payload(data, "content", "options", "items")

    async def create_option_variants(
        self,
        option_id: int,
        variants: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """POST /api/products/options/{option_id}/variants"""
        await self._ensure_not_panic_stopped()
        payload = {"variants": variants}
        if self._is_dry_run(
            "create_option_variants", {"option_id": int(option_id), **payload}
        ):
            return {"dry_run": True, "option_id": int(option_id)}

        data = await self._request(
            "POST",
            f"/api/products/options/{int(option_id)}/variants",
            json_body=payload,
            context="create_option_variants",
        )
        return data if isinstance(data, dict) else {"retval": 0, "result": data}

    async def create_activation_help_option(
        self,
        product_id: int,
        extra_price_usd: Decimal = Decimal("2.00"),
    ) -> dict[str, Any]:
        """
        Create optional paid activation assistance checkbox (+$2.00 USD) on a Digiseller product.
        POST /api/products/options (with 2-step /variants fallback if inline variants fail).
        """
        await self._ensure_not_panic_stopped()

        rate_val = Decimal(str(extra_price_usd)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)
        variant_entry: dict[str, Any] = {
            "name": [
                {"locale": "en-US", "value": "YES"},
                {"locale": "ru-RU", "value": "ДА"},
            ],
            "type": "priceplus",
            "rate": float(rate_val),
            "default": False,
            "order": 1,
        }
        base_payload: dict[str, Any] = {
            "product_id": int(product_id),
            "name": [
                {
                    "locale": "en-US",
                    "value": "Need help activating the key on your account?",
                },
                {
                    "locale": "ru-RU",
                    "value": "Нужна помощь с активацией ключа на ваш аккаунт?",
                },
            ],
            "type": "checkbox",
            "separate_content": False,
            "required": False,
            "modifier_visible": True,
            "order": 1,
        }
        payload: dict[str, Any] = {**base_payload, "variants": [variant_entry]}
        if self._is_dry_run("create_activation_help_option", payload):
            return {"dry_run": True, "product_id": int(product_id)}

        try:
            data = await self._request(
                "POST",
                "/api/products/options",
                json_body=payload,
                context="create_activation_help_option",
            )
        except DigisellerAPIError as exc:
            err_low = str(exc).lower()
            is_product_missing = (
                "product-0" in err_low
                or "product not found" in err_low
                or "товар не найден" in err_low
            )
            if is_product_missing:
                raise
            logger.warning(
                "Inline variants on POST /api/products/options failed for product_id={} ({}); "
                "retrying 2-step option + /variants flow.",
                product_id,
                exc,
            )
            opt_data = await self._request(
                "POST",
                "/api/products/options",
                json_body=base_payload,
                context="create_activation_help_option",
            )
            option_id = _extract_option_id(opt_data)
            if option_id <= 0:
                raise DigisellerAPIError(
                    -1,
                    f"create_activation_help_option: missing option_id in response ({opt_data})",
                ) from exc
            var_data = await self.create_option_variants(option_id, [variant_entry])
            merged = dict(opt_data) if isinstance(opt_data, dict) else {"retval": 0}
            merged["option_id"] = option_id
            if isinstance(var_data, dict):
                merged["variants_result"] = var_data.get("content", var_data)
            return merged

        option_id = _extract_option_id(data)
        if option_id <= 0:
            raise DigisellerAPIError(
                -1,
                f"create_activation_help_option: missing option_id in response ({data})",
            )
        if isinstance(data, dict):
            if "option_id" not in data:
                return {**data, "option_id": option_id}
            return data
        return {"retval": 0, "option_id": option_id, "result": data}

    async def update_delivery_form(
        self,
        product_id: int,
        redirect_url: str,
        *,
        auto_redirect: bool = True,
    ) -> None:
        """CONTRACTS.md §4.3 alias for configure_delivery_form."""
        await self.configure_delivery_form(
            product_id,
            redirect_url,
            auto_redirect=auto_redirect,
        )

    async def get_code_count(
        self,
        product_id: int,
        *,
        variant_id: Optional[int] = None,
    ) -> int:
        """
        Get auto-generated DigisellerCode inventory count.
        GET /api/product/content/code/count
        """
        params: dict[str, Any] = {"product_id": product_id}
        if variant_id is not None:
            params["variant_id"] = variant_id

        data = await self._request(
            "GET",
            "/api/product/content/code/count",
            params=params,
            context="get_code_count",
        )
        content = data.get("content") if isinstance(data, dict) else None
        raw_count = (
            content.get("count")
            if isinstance(content, dict) and content.get("count") is not None
            else (data.get("count") if isinstance(data, dict) else None)
        )
        if raw_count is None:
            raise DigisellerAPIError(-1, "get_code_count: missing count in response")
        return int(raw_count)

    async def set_code_count(
        self,
        product_id: int,
        count: int,
        *,
        variant_id: Optional[int] = None,
    ) -> None:
        """
        Set auto-generated DigisellerCode inventory count (-1 for unlimited).
        PUT /api/product/content/code/count
        """
        await self._ensure_not_panic_stopped()

        params: dict[str, Any] = {"product_id": product_id}
        if variant_id is not None:
            params["variant_id"] = variant_id
        payload = {"product_id": product_id, "count": count}

        if self._is_dry_run("set_code_count", {"params": params, "body": payload}):
            return None

        await self._request(
            "PUT",
            "/api/product/content/code/count",
            params=params,
            json_body=payload,
            context="set_code_count",
            allow_non_json_ok=True,
        )

    async def get_platform_categories(
        self, platform_id: int | str = "plati"
    ) -> list[dict[str, Any]]:
        """GET /api/dictionary/platforms/categories/{id} (e.g. 'plati', 'ggsel', 'wmcentre')."""
        try:
            data = await self._request(
                "GET",
                f"/api/dictionary/platforms/categories/{platform_id}",
                requires_auth=False,
                context="get_platform_categories",
            )
        except DigisellerAPIError as exc:
            if str(platform_id) == "1" and (
                "marketplace-2" in str(exc).lower() or "platform not found" in str(exc).lower()
            ):
                data = await self._request(
                    "GET",
                    "/api/dictionary/platforms/categories/plati",
                    requires_auth=False,
                    context="get_platform_categories",
                )
            else:
                raise
        return _extract_list_payload(data, "content", "categories", "category", "items")

    async def get_platform_subcategories(self, category_id: int) -> list[dict[str, Any]]:
        """GET /api/dictionary/platforms/subcategories/{category_id}"""
        data = await self._request(
            "GET",
            f"/api/dictionary/platforms/subcategories/{category_id}",
            requires_auth=False,
            context="get_platform_subcategories",
        )
        return _extract_list_payload(data, "content", "subcategories", "categories", "items")

    async def attach_platform_category(self, product_id: int, category_id: int) -> None:
        """
        Assign a platform category to a product.
        GET /api/product/platform/category/add/{product_id}/{category_id}
        """
        await self._ensure_not_panic_stopped()

        if self._is_dry_run(
            "attach_platform_category",
            {"product_id": product_id, "category_id": category_id},
        ):
            return None

        await self._request(
            "GET",
            f"/api/product/platform/category/add/{product_id}/{category_id}",
            context="attach_platform_category",
            allow_non_json_ok=True,
        )

    async def assign_platform_category(self, product_id: int, category_id: int) -> None:
        """CONTRACTS.md §4.3 alias for attach_platform_category."""
        await self.attach_platform_category(product_id, category_id)

    async def search_cataloguer_category(self, game_title: str) -> int:
        """
        Resolve the best-matching Plati cataloguer category ID under ``Games`` (``33177``)
        via ``GET /api/cataloguer/front/categories/searchByCategoryName``.
        Falls back to ``33177`` (``Games``) if no specific game node matches cleanly.
        """
        from src.modules.market_scanner._editions import strip_edition_markers
        from src.modules.market_scanner.xbox_catalog import _clean_autosuggest_query

        clean_query = strip_edition_markers(_clean_autosuggest_query(game_title)) or game_title
        clean_query = re.sub(r"\s+", " ", clean_query).strip()
        if not clean_query:
            return CATALOGUER_GAMES_ROOT_ID

        cache = getattr(self, "_cataloguer_cat_cache", None)
        if cache is None:
            cache = {}
            self._cataloguer_cat_cache = cache
        cache_k = clean_query.lower()
        if cache_k in cache:
            return cache[cache_k]

        try:
            data = await self._request(
                "GET",
                "/api/cataloguer/front/categories/searchByCategoryName",
                requires_auth=False,
                params={"ownerId": "plati", "name": clean_query, "lang": "en-US"},
                context="search_cataloguer_category",
            )
        except Exception as exc:
            logger.debug("Cataloguer search failed for {!r}: {}", clean_query, exc)
            return CATALOGUER_GAMES_ROOT_ID

        content = data.get("content") if isinstance(data, dict) else None
        if not isinstance(content, list):
            cache[cache_k] = CATALOGUER_GAMES_ROOT_ID
            return CATALOGUER_GAMES_ROOT_ID

        norm_q = re.sub(r"[^a-z0-9]+", " ", cache_k).strip()
        q_tokens = set(norm_q.split()) - {"the", "a", "an", "of"}
        best_score: tuple[int, int, int] = (0, 0, -1)
        best_cid = CATALOGUER_GAMES_ROOT_ID

        def _walk_games_nodes(node: Any) -> list[dict[str, Any]]:
            collected_nodes: list[dict[str, Any]] = []
            if isinstance(node, dict):
                collected_nodes.append(node)
                children = node.get("children")
                if isinstance(children, dict):
                    collected_nodes.extend(_walk_games_nodes(children))
                elif isinstance(children, list):
                    for ch in children:
                        collected_nodes.extend(_walk_games_nodes(ch))
            elif isinstance(node, list):
                for entry in node:
                    collected_nodes.extend(_walk_games_nodes(entry))
            return collected_nodes

        for root in content:
            if not isinstance(root, dict):
                continue
            root_id = _to_int(root.get("category_id") or root.get("id"), default=0)
            root_name = _preferred_en_name(root.get("name")).strip().lower()
            if root_id != CATALOGUER_GAMES_ROOT_ID and root_name != "games":
                continue
            for node in _walk_games_nodes(root):
                cid = _to_int(node.get("category_id") or node.get("id"), default=0)
                if cid <= 0 or cid == CATALOGUER_GAMES_ROOT_ID:
                    continue
                node_name = _preferred_en_name(node.get("name")).strip()
                norm_node = re.sub(r"[^a-z0-9]+", " ", node_name.lower()).strip()
                if not norm_node:
                    continue
                node_tokens = set(norm_node.split()) - {"the", "a", "an", "of"}
                if not node_tokens:
                    continue
                is_leaf = 1 if node.get("has_child_categories") in (False, None) else 0
                use_cnt = _to_int(node.get("total_actual_use_count") or node.get("use_count"), default=0)
                if norm_node == norm_q:
                    cand_score = (3, is_leaf, use_cnt)
                elif q_tokens and node_tokens == q_tokens:
                    cand_score = (2, is_leaf, use_cnt)
                elif q_tokens and q_tokens.issubset(node_tokens) and len(node_tokens) <= len(q_tokens) + 1:
                    cand_score = (1, is_leaf, use_cnt)
                else:
                    continue
                if cand_score > best_score:
                    best_score = cand_score
                    best_cid = cid

        cache[cache_k] = best_cid
        return best_cid

    async def get_cataloguer_attributes(self, cataloguer_category_id: int) -> list[dict[str, Any]]:
        """
        Fetch attribute definitions & allowed values for ``cataloguer_category_id``
        via ``GET /api/cataloguer/{cataloguer_category_id}/attributes?token=...``.
        """
        cid = int(cataloguer_category_id)
        if cid <= 0:
            return []
        cache = getattr(self, "_cataloguer_attr_cache", None)
        if cache is None:
            cache = {}
            self._cataloguer_attr_cache = cache
        if cid in cache:
            return cache[cid]

        try:
            data = await self._request(
                "GET",
                f"/api/cataloguer/{cid}/attributes",
                requires_auth=True,
                context="get_cataloguer_attributes",
            )
        except Exception as exc:
            logger.debug("Cataloguer attributes fetch failed for category {}: {}", cid, exc)
            return []

        content = data.get("content") if isinstance(data, dict) else None
        schema = [item for item in content if isinstance(item, dict)] if isinstance(content, list) else []
        if schema:
            cache[cid] = schema
        return schema

    async def resolve_xbox_cataloguer_placement(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        explicit_cataloguer_category_id: Optional[int] = None,
    ) -> tuple[int, list[dict[str, int]]]:
        """
        Resolve ``(cataloguer_category_id, cataloguer_attributes)`` assigning
        ``Platform=Xbox``, ``Content type=Keys``, and optional ``Edition`` for Plati filter visibility.
        """
        cat_id = (
            int(explicit_cataloguer_category_id)
            if explicit_cataloguer_category_id is not None and int(explicit_cataloguer_category_id) > 0
            else await self.search_cataloguer_category(game_title)
        )
        schema = await self.get_cataloguer_attributes(cat_id)
        attrs = select_xbox_key_cataloguer_attributes(schema, edition=edition)

        def _has_platform_attr(s: Sequence[dict[str, Any]], picked: Sequence[dict[str, int]]) -> bool:
            picked_ids = {int(a["attribute_id"]) for a in picked}
            for item in s:
                aid = _to_int(item.get("attribute_id") or item.get("id"), default=0)
                if aid not in picked_ids:
                    continue
                labels = " ".join(val.lower() for _, val in _localized_names(item.get("name")))
                if "platform" in labels or "платформ" in labels:
                    return True
            return False

        if cat_id != CATALOGUER_GAMES_ROOT_ID and (not schema or not _has_platform_attr(schema, attrs)):
            cat_id = CATALOGUER_GAMES_ROOT_ID
            schema = await self.get_cataloguer_attributes(cat_id)
            attrs = select_xbox_key_cataloguer_attributes(schema, edition=edition)

        if cat_id == CATALOGUER_GAMES_ROOT_ID and not attrs:
            attrs = [
                {
                    "attribute_id": DEFAULT_XBOX_PLATFORM_ATTR[0],
                    "attribute_value_id": DEFAULT_XBOX_PLATFORM_ATTR[1],
                },
                {
                    "attribute_id": DEFAULT_KEYS_TYPE_ATTR[0],
                    "attribute_value_id": DEFAULT_KEYS_TYPE_ATTR[1],
                },
            ]
        return cat_id, attrs

    async def update_product_category(
        self,
        product_id: int,
        category_id: int,
        *,
        subcategory_id: Optional[int] = None,
        cataloguer_attributes: Optional[Sequence[dict[str, int]]] = None,
    ) -> dict[str, Any]:
        """
        Replace a listing's Plati catalog placement using the UniqueFixed edit API.
        POST /api/product/edit/uniquefixed/{product_id}
        """
        await self._ensure_not_panic_stopped()
        pid = int(product_id)
        cid = int(category_id)
        cat_entry: dict[str, Any] = {
            "owner": 1,
            "category_id": cid,
        }
        if subcategory_id is not None and int(subcategory_id) > 0:
            cat_entry["cataloguer_category_id"] = int(subcategory_id)
        clean_cat_attrs = _normalize_cataloguer_attributes(cataloguer_attributes)
        if clean_cat_attrs:
            cat_entry["cataloguer_attributes"] = clean_cat_attrs

        if self._is_dry_run(
            "update_product_category",
            {"product_id": pid, "categories": [cat_entry]},
        ):
            return {"dry_run": True, "product_id": pid, "category_id": cid}

        result = await self._request(
            "POST",
            f"/api/product/edit/uniquefixed/{pid}",
            json_body={"categories": [cat_entry]},
            context="update_product_category",
            allow_non_json_ok=True,
        )
        return result if isinstance(result, dict) else {"retval": 0, "product_id": pid, "category_id": cid}

    async def upload_preview_image(
        self,
        product_id: int,
        image_url: Optional[str] = None,
        *,
        image_bytes: Optional[bytes] = None,
        filename: str = "cover.jpg",
        content_type: str = "image/jpeg",
    ) -> None:
        """
        Upload cover art preview image via multipart/form-data.
        POST /api/product/preview/add/images/{product_id}
        """
        await self._ensure_not_panic_stopped()

        if self._is_dry_run(
            "upload_preview_image",
            {"product_id": product_id, "image_url": image_url, "has_bytes": image_bytes is not None},
        ):
            return None

        file_bytes = image_bytes
        upload_name = filename
        upload_mime = content_type
        if file_bytes is None:
            if not image_url:
                raise ValueError("Either image_url or image_bytes must be provided")
            try:
                img_resp = await self._http.get(image_url)
            except httpx.HTTPError as exc:
                raise DigisellerAPIError(-1, f"Failed to download preview image: {exc}") from exc
            if img_resp.status_code >= 400:
                raise DigisellerAPIError(
                    img_resp.status_code,
                    f"Preview image download HTTP {img_resp.status_code}",
                )
            file_bytes = img_resp.content
            upload_mime = img_resp.headers.get("content-type", content_type).split(";")[0].strip()
            path_name = PurePosixPath(urlparse(image_url).path).name
            if path_name:
                upload_name = path_name

        await self._request(
            "POST",
            f"/api/product/preview/add/images/{product_id}",
            files={"file": (upload_name, file_bytes, upload_mime)},
            context="upload_preview_image",
            allow_non_json_ok=True,
        )

    async def add_preview_image(self, product_id: int, image_url: str) -> None:
        """CONTRACTS.md §4.3 alias for upload_preview_image."""
        await self.upload_preview_image(product_id, image_url)

    # ------------------------------------------------------------------ #
    #  Status & Price Management (Mutating)                                #
    # ------------------------------------------------------------------ #

    async def _run_serialized_queue_write(
        self,
        action_label: str,
        send_fn: Callable[[], Awaitable[Any]],
        *,
        deadline_mono: Optional[float] = None,
    ) -> Any:
        """
        Serialize Digiseller async-queue writes (``set_product_active`` &
        ``update_prices_bulk``) behind ``self._async_queue_lock`` with a minimum
        ``1.0s`` spacing and 4-attempt ``(3.0s, 6.0s, 10.0s, 15.0s)`` backoff on
        HTTP 400 queue-limit errors while honoring any remaining wall-clock budget.
        """
        eff_deadline = (
            deadline_mono
            if deadline_mono is not None
            else _active_write_deadline_mono.get()
        )
        async with self._async_queue_lock:
            if self._last_queue_write_mono > 0.0 and self._min_queue_interval_s > 0.0:
                now_m = _queue_monotonic()
                wait_s = round(
                    self._min_queue_interval_s - (now_m - self._last_queue_write_mono),
                    4,
                )
                if wait_s > 0.0:
                    if eff_deadline is not None and (now_m + wait_s) >= eff_deadline:
                        raise DigisellerAPIError(
                            400,
                            f"{action_label}: remaining wall-clock budget exhausted before queue spacing ({wait_s:.2f}s needed)",
                        )
                    await asyncio.sleep(wait_s)

            for attempt in range(len(_QUEUE_LIMIT_BACKOFF_SECONDS) + 1):
                try:
                    result = await send_fn()
                    self._last_queue_write_mono = _queue_monotonic()
                    return result
                except DigisellerAPIError as exc:
                    self._last_queue_write_mono = _queue_monotonic()
                    if (
                        attempt >= len(_QUEUE_LIMIT_BACKOFF_SECONDS)
                        or not _is_digiseller_queue_limit_error(exc)
                    ):
                        raise
                    delay = _QUEUE_LIMIT_BACKOFF_SECONDS[attempt]
                    now_after = _queue_monotonic()
                    if eff_deadline is not None and (now_after + delay) >= eff_deadline:
                        logger.warning(
                            "Digiseller task queue limit hit on {}, but remaining wall-clock "
                            "budget ({:.1f}s) < backoff {:.1f}s; aborting retry.",
                            action_label,
                            max(0.0, eff_deadline - now_after),
                            delay,
                        )
                        raise
                    logger.warning(
                        "Digiseller task queue limit hit on {}; retrying ({}/{}) after {:.1f}s...",
                        action_label,
                        attempt + 1,
                        len(_QUEUE_LIMIT_BACKOFF_SECONDS),
                        delay,
                    )
                    await asyncio.sleep(delay)

    async def set_product_active(
        self,
        product_id: int,
        is_active: bool,
        *,
        deadline_mono: Optional[float] = None,
    ) -> None:
        """
        Enable or pause a listing via POST /api/product/edit/V2/status.

        Emergency pauses (``is_active=False``) intentionally bypass ``PANIC_STOP``
        so operators and expiry guards can always take listings offline.
        """
        if is_active:
            await self._ensure_not_panic_stopped()

        payload = {
            "new_status": "enabled" if is_active else "disabled",
            "products": [product_id],
        }
        if self._is_dry_run("set_product_active", payload):
            return None

        await self._run_serialized_queue_write(
            f"set_product_active({product_id}, {is_active})",
            lambda: self._request(
                "POST",
                "/api/product/edit/V2/status",
                json_body=payload,
                context="set_product_active",
                allow_non_json_ok=True,
            ),
            deadline_mono=deadline_mono,
        )
        return None

    async def update_prices_bulk(
        self,
        prices_by_product: dict[int, Decimal],
        *,
        deadline_mono: Optional[float] = None,
    ) -> None:
        """
        Bulk-update product prices via POST /api/product/edit/prices.
        """
        await self._ensure_not_panic_stopped()
        if not prices_by_product:
            return None

        payload = [
            {
                "product_id": int(pid),
                "price": float(Decimal(str(price)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)),
            }
            for pid, price in prices_by_product.items()
        ]
        if self._is_dry_run("update_prices_bulk", payload):
            return None

        await self._run_serialized_queue_write(
            f"update_prices_bulk({len(payload)} items)",
            lambda: self._request(
                "POST",
                "/api/product/edit/prices",
                json_body=payload,
                context="update_prices_bulk",
                allow_non_json_ok=True,
            ),
            deadline_mono=deadline_mono,
        )
        return None

    # ------------------------------------------------------------------ #
    #  Sales, Order Chat, Verification & Catalog Queries (Read + Reply)    #
    # ------------------------------------------------------------------ #

    async def get_recent_sales(
        self,
        *,
        date_start: Optional[datetime] = None,
        date_finish: Optional[datetime] = None,
        product_ids: Optional[list[int]] = None,
        returned: int = 0,
        page: int = 1,
        rows: int = 50,
        now: Optional[datetime] = None,
        lookback_hours: int = 24 * 7,
        finish_buffer_hours: int = SALES_FINISH_BUFFER_HOURS,
    ) -> dict[str, Any]:
        """
        POST /api/seller-sells/v2

        Formats ``date_start`` and ``date_finish`` strictly in Moscow Time (``MSK``, ``UTC+3``),
        applying a ``+1 hour`` MSK safety buffer when ``date_finish`` is omitted so brand-new
        sales paid seconds ago in MSK are never excluded.
        """
        start_str, finish_str = format_digiseller_msk_window(
            date_start=date_start,
            date_finish=date_finish,
            now=now,
            lookback_hours=lookback_hours,
            finish_buffer_hours=finish_buffer_hours,
        )

        payload: dict[str, Any] = {
            "id_seller": self._auth.seller_id,
            "date_start": start_str,
            "date_finish": finish_str,
            "returned": returned,
            "page": page,
            "rows": rows,
        }
        if product_ids is not None:
            payload["product_ids"] = product_ids
        if self._auth.is_configured:
            payload["sign"] = self._auth.build_sales_signature(
                product_ids=product_ids,
                date_start=start_str,
                date_finish=finish_str,
                returned=returned,
                page=page,
                rows=rows,
            )

        data = await self._request(
            "POST",
            "/api/seller-sells/v2",
            json_body=payload,
            context="get_recent_sales",
        )
        return data if isinstance(data, dict) else {"rows": data}

    async def list_seller_sales(
        self,
        *,
        date_start: Optional[datetime] = None,
        date_finish: Optional[datetime] = None,
        page: int = 1,
        rows: int = 50,
        now: Optional[datetime] = None,
        lookback_hours: int = DEFAULT_SALES_LOOKBACK_HOURS,
        finish_buffer_hours: int = SALES_FINISH_BUFFER_HOURS,
    ) -> dict[str, Any]:
        """
        CONTRACTS.md §4.3 seller sales poller query (``POST /api/seller-sells/v2``).

        Defaults ``date_start`` to ``now_msk - 24h`` and ``date_finish`` to
        ``now_msk + 1h`` (strictly in ``MSK / UTC+3`` with a 1-hour safety buffer).
        """
        return await self.get_recent_sales(
            date_start=date_start,
            date_finish=date_finish,
            page=page,
            rows=rows,
            now=now,
            lookback_hours=lookback_hours,
            finish_buffer_hours=finish_buffer_hours,
        )

    async def get_order_chat_messages(self, invoice_id: str) -> list[dict[str, Any]]:
        """GET /api/debates/v2"""
        data = await self._request(
            "GET",
            "/api/debates/v2",
            params={"id_i": invoice_id},
            context="get_order_chat_messages",
        )
        return _extract_list_payload(data, "items", "messages", "content")

    async def get_chat_messages(self, invoice_id: str) -> list[dict[str, Any]]:
        """CONTRACTS.md §4.3 alias for get_order_chat_messages."""
        return await self.get_order_chat_messages(invoice_id)

    async def reply_to_order_chat(self, invoice_id: str, message: str) -> None:
        """POST /api/debates/v2"""
        await self._ensure_not_panic_stopped()

        payload = {"id_i": invoice_id, "message": message}
        if self._is_dry_run("reply_to_order_chat", payload):
            return None

        await self._request(
            "POST",
            "/api/debates/v2",
            params={"id_i": invoice_id},
            json_body=payload,
            context="reply_to_order_chat",
            allow_non_json_ok=True,
        )

    async def reply_to_chat(self, invoice_id: str, message: str) -> None:
        """CONTRACTS.md §4.3 alias for reply_to_order_chat."""
        await self.reply_to_order_chat(invoice_id, message)

    async def verify_unique_code(
        self,
        unique_code: str,
        *,
        expected_product_id: Optional[int] = None,
    ) -> dict[str, Any]:
        """
        Verify a Digiseller buyer ``unique_code`` via GET /api/purchases/unique-code/{unique_code}.

        Validates against Digiseller's live response schema (``retval == 0``, valid
        ``inv`` & ``id_goods``, and paid/non-refuted ``unique_code_state``; Digiseller
        does not include a ``paid`` field on live responses, though ``paid == 0`` is
        still rejected if explicitly present).

        Returns a normalized dict containing ``invoice_id``, ``product_id``,
        ``unique_code_state``, ``raw``, plus top-level Digiseller fields.
        Raises ``DigisellerPaymentUnverifiedError`` if unpaid, refuted, invalid, or mismatched.
        """
        code = unique_code.strip()
        if not code:
            raise DigisellerPaymentUnverifiedError("unique_code must not be empty")

        token = await self._auth.get_token(http=self._http)
        url = f"{self._base_url}/api/purchases/unique-code/{code}"
        try:
            response = await self._http.get(
                url,
                params={"token": token},
                headers={"Accept": "application/json"},
            )
        except httpx.HTTPError as exc:
            raise DigisellerAPIError(-1, f"verify_unique_code: HTTP request failed: {exc}") from exc

        if response.status_code in (400, 404):
            raise DigisellerPaymentUnverifiedError(
                f"Unique code verification failed (HTTP {response.status_code})"
            )
        if response.status_code >= 500:
            raise DigisellerAPIError(
                response.status_code,
                f"verify_unique_code: HTTP {response.status_code} - {response.text[:300]}",
            )

        try:
            data = response.json()
        except ValueError as exc:
            raise DigisellerAPIError(-1, "verify_unique_code: invalid JSON response") from exc

        if not isinstance(data, dict):
            raise DigisellerPaymentUnverifiedError("Invalid unique_code verification response")

        retval = data.get("retval")
        if retval not in (0, "0"):
            raise DigisellerPaymentUnverifiedError(
                f"Unique code rejected (retval={retval}): {_extract_error_message(data)}"
            )

        content = data.get("content") if isinstance(data.get("content"), dict) else {}

        # Reject if an explicit paid flag is present and falsy/0 (e.g. test fixtures or legacy wrappers)
        if "paid" in data or "paid" in content:
            paid_flag = data.get("paid") if "paid" in data else content.get("paid")
            if paid_flag not in (1, "1", True):
                raise DigisellerPaymentUnverifiedError(
                    f"Unique code {code[:6]}*** is not paid (paid={paid_flag!r})"
                )
        else:
            paid_flag = None

        raw_inv = _first_not_none(
            data.get("inv"),
            data.get("invoice_id"),
            data.get("id_i"),
            content.get("inv"),
            content.get("invoice_id"),
            content.get("id_i"),
        )
        invoice_id = str(raw_inv).strip() if raw_inv not in (None, "") else ""
        if not invoice_id or invoice_id == "0" or (invoice_id.isdigit() and int(invoice_id) <= 0):
            raise DigisellerPaymentUnverifiedError(
                f"Unique code {code[:6]}*** missing valid invoice ID (inv={raw_inv!r})"
            )

        raw_pid = _first_not_none(
            data.get("id_goods"),
            data.get("product_id"),
            content.get("id_goods"),
            content.get("product_id"),
        )
        product_id = _to_int(raw_pid, default=0)
        if product_id <= 0:
            raise DigisellerPaymentUnverifiedError(
                f"Unique code {code[:6]}*** missing valid product ID (id_goods={raw_pid!r})"
            )

        raw_ucs = _first_not_none(
            data.get("unique_code_state"),
            content.get("unique_code_state"),
        )
        ucs_dict: dict[str, Any] = {}
        ucs_state: Optional[int] = None
        if isinstance(raw_ucs, dict):
            ucs_dict = dict(raw_ucs)
            if raw_ucs.get("state") is not None:
                ucs_state = _to_int(raw_ucs.get("state"), default=-1)
                ucs_dict["state"] = ucs_state
        elif raw_ucs is not None:
            ucs_state = _to_int(raw_ucs, default=-1)
            ucs_dict = {"state": ucs_state}

        if ucs_state is not None:
            if ucs_state == 4:
                raise DigisellerPaymentUnverifiedError(
                    f"Unique code {code[:6]}*** delivery was refuted/rejected (unique_code_state=4)"
                )
            if ucs_state not in _VALID_PAID_UNIQUE_CODE_STATES:
                raise DigisellerPaymentUnverifiedError(
                    f"Unique code {code[:6]}*** has invalid unique_code_state={ucs_state!r}"
                )
        else:
            date_pay = str(
                _first_not_none(data.get("date_pay"), content.get("date_pay"), "")
            ).strip()
            if paid_flag not in (1, "1", True) and not date_pay:
                raise DigisellerPaymentUnverifiedError(
                    f"Unique code {code[:6]}*** missing payment state (no unique_code_state, paid, or date_pay)"
                )

        if expected_product_id is not None and product_id != expected_product_id:
            raise DigisellerPaymentUnverifiedError(
                f"Unique code product_id={raw_pid!r} does not match expected {expected_product_id}"
            )

        raw_payload = dict(data)
        normalized = dict(data)
        normalized.update(
            {
                "invoice_id": invoice_id,
                "product_id": product_id,
                "unique_code_state": ucs_dict,
                "raw": raw_payload,
            }
        )
        return normalized

    async def confirm_unique_code_delivery(self, unique_code: str) -> bool:
        """
        Mark a Digiseller ``unique_code`` as delivered on Digiseller via
        ``PUT /api/purchases/unique-code/{unique_code}/deliver?token={token}``.

        Accepts JSON ``retval == 0``, empty/non-JSON HTTP 2xx acknowledgments,
        and idempotent already-delivered responses (``retval == 4`` /
        ``"сообщение о доставке уже"``).
        Respects ``PANIC_STOP`` and ``settings.DRY_RUN``.
        Returns ``True`` when confirmed (or simulated in DRY_RUN), ``False`` on failure
        (recording the exact error message in ``self.last_confirm_error``).
        """
        self.last_confirm_error = None
        await self._ensure_not_panic_stopped()
        code = (unique_code or "").strip().upper()
        if not code:
            self.last_confirm_error = "empty unique_code provided"
            logger.warning("confirm_unique_code_delivery: empty unique_code provided")
            return False

        if self._is_dry_run("confirm_unique_code_delivery", {"unique_code": code}):
            return True

        try:
            await self._request(
                "PUT",
                f"/api/purchases/unique-code/{code}/deliver",
                context="confirm_unique_code_delivery",
                allow_non_json_ok=True,
            )
            return True
        except DigisellerAPIError as exc:
            err_msg = str(exc)
            err_low = err_msg.lower()
            if "сообщение о доставке уже" in err_low or (
                "already" in err_low and "deliver" in err_low
            ):
                logger.info(
                    "confirm_unique_code_delivery: code={}*** was already marked delivered on Digiseller ({})",
                    code[:6],
                    err_msg,
                )
                return True
            self.last_confirm_error = err_msg
            logger.warning(
                "confirm_unique_code_delivery failed for code={}***: {}",
                code[:6],
                err_msg,
            )
            return False

    async def get_product_data(self, product_id: int) -> dict[str, Any]:
        """
        Fetch live product metadata and USD price via
        GET /api/products/{product_id}/data?currency=USD&lang=en-US.
        """
        data = await self._request(
            "GET",
            f"/api/products/{int(product_id)}/data",
            requires_auth=False,
            params={"currency": "USD", "lang": "en-US"},
            context="get_product_data",
        )
        return data if isinstance(data, dict) else {}

    async def get_seller_goods(
        self,
        page: int = 1,
        rows: int = 100,
    ) -> list[dict[str, Any]]:
        """
        Fetch the seller's live products on Digiseller/Plati sorted by sales count.
        POST /api/seller-goods
        """
        payload = {
            "id_seller": self.auth.seller_id,
            "order_col": "cntsell",
            "order_dir": "desc",
            "rows": rows,
            "page": page,
            "currency": "USD",
        }
        data = await self._request(
            "POST",
            "/api/seller-goods",
            requires_auth=self._auth.is_configured,
            json_body=payload,
            context="get_seller_goods",
        )
        return _extract_list_payload(
            data, "rows", "products", "product", "goods", "content", "items"
        )

    async def list_seller_products(
        self,
        page: int = 1,
        rows: int = 100,
    ) -> list[dict[str, Any]]:
        """
        Alias for ``get_seller_goods`` returning the seller's Digiseller products.
        POST /api/seller-goods
        """
        return await self.get_seller_goods(page=page, rows=rows)

    async def get_bulk_products_info(
        self,
        product_ids: list[int],
    ) -> dict[int, DigisellerProduct]:
        """
        Fetch USD product prices and metadata via POST /api/products/list2 (base_currency="USD").
        """
        unique_ids = list(dict.fromkeys(int(pid) for pid in product_ids if int(pid) > 0))
        if not unique_ids:
            return {}

        token: Optional[str] = None
        if self._auth.is_configured:
            token = await self._auth.get_token(http=self._http)

        result: dict[int, DigisellerProduct] = {}
        for idx in range(0, len(unique_ids), 100):
            chunk = unique_ids[idx : idx + 100]
            payload: dict[str, Any] = {
                "ids": chunk,
                "base_currency": "USD",
                "currency": "USD",
                "lang": "en-US",
            }
            if token:
                payload["token"] = token

            data = await self._request(
                "POST",
                "/api/products/list2",
                requires_auth=False,
                json_body=payload,
                context="get_bulk_products_info",
            )
            items = _extract_list_payload(data, "products", "content", "items")

            for item in items:
                pid = _to_int(_first_not_none(item.get("id"), item.get("product_id")), default=0)
                if pid <= 0:
                    continue

                prices = item.get("prices") if isinstance(item.get("prices"), dict) else {}
                default_prices = prices.get("default") if isinstance(prices.get("default"), dict) else {}
                base_currency = str(item.get("base_currency") or "").upper()
                raw_price = _first_not_none(
                    item.get("price_usd"),
                    item.get("base_price") if base_currency == "USD" else None,
                    default_prices.get("USD"),
                    prices.get("USD"),
                    item.get("price"),
                )
                price_usd = _to_decimal_2dp(raw_price) or Decimal("0.00")

                is_active = True
                for flag_key in ("is_active", "enabled", "is_available", "in_stock"):
                    if flag_key in item and item[flag_key] in (
                        0,
                        "0",
                        False,
                        "false",
                        "disabled",
                        "inactive",
                    ):
                        is_active = False
                        break
                state_str = str(item.get("status") or item.get("state") or "").strip().lower()
                if state_str in {"disabled", "inactive", "hidden", "off"}:
                    is_active = False

                sub_raw = item.get("subcategory_id")
                result[pid] = DigisellerProduct(
                    product_id=pid,
                    name=str(item.get("name") or item.get("title") or ""),
                    price_usd=price_usd,
                    category_id=_to_int(item.get("category_id"), default=0),
                    subcategory_id=_to_int(sub_raw, default=0) if sub_raw is not None else None,
                    is_active=is_active,
                    code_count=_to_int(
                        _first_not_none(item.get("num_in_stock"), item.get("code_count")),
                        default=0,
                    ),
                    sales_count=_to_int(
                        _first_not_none(
                            item.get("cnt_sell"),
                            item.get("sales_count"),
                            item.get("sells"),
                        ),
                        default=0,
                    ),
                )
        return result

    async def check_positive_review(
        self,
        invoice_id: Optional[str] = None,
        product_id: Optional[int] = None,
        *,
        seller_id: Optional[int] = None,
        page: int = 1,
        rows: int = 50,
    ) -> bool:
        """
        Check whether a positive review exists for an order (invoice_id) or product via GET /api/reviews.
        """
        if invoice_id is None and product_id is None:
            raise ValueError("Either invoice_id or product_id must be provided")

        sid = seller_id if seller_id is not None else self._auth.seller_id
        params: dict[str, Any] = {
            "seller_id": sid,
            "type": "good",
            "page": page,
            "rows": rows,
        }
        if product_id is not None:
            params["product_id"] = product_id

        data = await self._request(
            "GET",
            "/api/reviews",
            requires_auth=False,
            params=params,
            context="check_positive_review",
        )
        reviews = _extract_list_payload(data, "review", "reviews", "items", "content")
        positive_reviews = [
            rev
            for rev in reviews
            if str(rev.get("type") or "good").lower() == "good"
        ]

        if invoice_id is not None:
            target = str(invoice_id)
            return any(
                str(rev.get("invoice_id") or rev.get("id_i") or "") == target
                for rev in positive_reviews
            )
        return len(positive_reviews) > 0
