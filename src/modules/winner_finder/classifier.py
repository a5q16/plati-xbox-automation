"""
src/modules/winner_finder/classifier.py
=======================================
Four-Layer Deterministic + Groq Structured-JSON Classifier for Plati/Digiseller
competitor listings.

Layers:
  1. Category / Facet provenance + Stock / Own-Seller guards
  2. Product Identity & Canonical Edition (allowing benign ``"1"`` on first-entry
     games like ``Red Dead Redemption 1`` when target has no sequel number)
  3. Delivery Type classification into:
       ``"key_25digit" | "account" | "activation" | "dlc" | "service_or_bot" | "unknown"``
     (explicitly catching trading bots, coin/service ads, rentals, credential
     prompts inside ``product["options"]``, and option-hidden activations)
  4. Statistical Price Anomaly Signal + Groq Structured-JSON Fallback
     (``LLM_API_BASE_URL/chat/completions``, ``response_format={"type": "json_object"}``,
     12s timeout, rate-limited, strict Pydantic validation, FAIL-CLOSED when API key
     is missing, HTTP fails, ``confidence < WINNER_LLM_CONFIDENCE_THRESHOLD``, or
     ``delivery_type != "key_25digit"``).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import re
import statistics
import time
from typing import Any, Optional, Sequence

import httpx
from loguru import logger
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.db.models import SystemSetting
from src.modules.market_scanner._editions import (
    detect_description_edition_conflict,
    editions_match,
    extract_edition,
    normalize_title_punctuation,
)
from src.modules.market_scanner.plati_analyzer import (
    _BARE_HOME_RE,
    _BENIGN_HOME_FEATURE_RE,
    _COLLECTION_OR_BUNDLE_RE,
    _DESC_CURRENCY_OR_SUB_RE,
    _DESC_DLC_OR_ADDON_RE,
    _DIGITAL_KEY_SIGNAL_RE,
    _DIGIT_TO_ROMAN,
    _DLC_OR_SUB_RE,
    _FACET_BAD_RE,
    _NEGATED_PLATFORM_RE,
    _OPTION_ACCOUNT_ACTIVATION_RE,
    _OPTION_CREDENTIAL_LABEL_RE,
    _OTHER_PLATFORM_TITLE_RE,
    _PROMO_NUMBER_RE,
    _ROMAN_TO_DIGIT,
    _SAFE_DESC_NEGATIONS_RE,
    _STRICT_DESC_REJECT_RE,
    _STRICT_TITLE_REJECT_RE,
    _WORD_RE,
    _XBOX_PLATFORM_RE,
    _clean_search_query,
    _collection_title_has_foreign_qualifier,
    _core_title_tokens,
    _normalize_match_numbers,
    _serialize_and_check_options,
    _strip_html,
    strip_edition_markers,
)
from src.modules.winner_finder.schemas import (
    ClassificationVerdict,
    DeliveryType,
    LLMClassificationResult,
    PlatiRawListing,
)

# Trading bots, coin/service ads, rentals, boosts (Layer 3)
_SERVICE_OR_BOT_RE = re.compile(
    r"(?:"
    r"\b(?:trading|trade|snipe|sniping|coin|market|auto[\s\-]*buy(?:er)?)\s*bots?\b|"
    r"\btrader\b(?:\s*[-—–:]\s*(?:trading|bot|service|helper|tool))?|"
    r"трейд[\s\-]*бот\w*|торгов\w*\s+бот\w*|снайп[\s\-]*бот\w*|"
    r"\bcoin\s*(?:transfer|delivery|service|farm(?:ing)?|bot)\b|"
    r"\b(?:boost|boosting|coaching|carry)\s*(?:service|order)?\b|"
    r"\brent(?:al)?\b|аренда|"
    r"\bproduct\s+type\s*[:\-]\s*(?:purchase\s+)?service\b|"
    r"\btrading\s+bot\b"
    r")",
    re.IGNORECASE,
)

# Service-only title patterns (kept separate from optional upsell notes in description)
_SERVICE_TITLE_RE = re.compile(
    r"(?:"
    r"услуг\w*\s+(?:по\s+)?(?:активац|покупк|доставк|настройк)\w*|"
    r"помощь\s+(?:в|с)\s+активац\w*|"
    r"\bkey\s+activation\s+service\b"
    r")",
    re.IGNORECASE,
)

# Optional upsell sentences inside legitimate key descriptions (e.g. LMAO_94 #5957900)
_OPTIONAL_UPSELL_SENTENCE_RE = re.compile(
    r"(?:\bif\s+necessary\b[^.!?\n]*https?://\S+|"
    r"при\s+необходимости\b[^.!?\n]*https?://\S+)",
    re.IGNORECASE,
)

# Explicit account-credential / shared-account phrases safe for description scanning
# (excludes bare "account" which appears in "bound to your Microsoft account" on real keys)
_ACCOUNT_DESC_RE = re.compile(
    r"(?:"
    r"\bshared\s+(?:account|profile|login|access|library|xbox|console|offline)\b|"
    r"общий\s+аккаунт|общая\s+учетн\w*|домашний\s+аккаунт|домашний\s+xbox|"
    r"семейный\s+доступ|\bfamily\s+sharing\b|смена\s+домашней\s+консоли|"
    r"\boffline\b|офф?лайн|"
    r"\bp[123]\b|\bп[123]\b|с\s+заходом|"
    r"данные\s+(?:для\s+входа|от\s+(?:вашего\s+|своего\s+)?(?:аккаунт\w*|учетн\w*))|"
    r"передач\w*\s+аккаунт\w*|требуется\s+(?:доступ|вход)\s+(?:к|в)\s+аккаунт\w*|"
    r"(?:логин|почт\w*)\s*(?:и|/|\+)\s*парол\w*|резервн\w*\s+код\w*|код\s+подтверждения|\b2fa\b|"
    r"\bemail\s*(?:and|&|/|\+)\s*pass(?:word)?\b|"
    r"\b(?:provide|send|give|share)\s+(?:us\s+)?(?:your\s+)?(?:account\s+)?(?:login|credentials|password)\b"
    r")",
    re.IGNORECASE,
)

# Explicit account-activation phrases (distinct from standalone account login)
_ACTIVATION_PHRASE_RE = re.compile(
    r"(?:"
    r"покупка\s+(?:игры\s+)?на\s+(?:ваш|свой|любой)?\s*аккаунт\w*|"
    r"(?:купим|оформим|приобретем|активируем)\s+(?:игру\s+)?(?:на|для)\s+(?:ваш\w*|сво\w*|любо\w*)\s+аккаунт\w*|"
    r"активац\w*\s+на\s+(?:ваш|свой|наш|новый|любой)\s+аккаунт\w*|"
    r"на\s+(?:ваш|свой)\s+(?:личный\s+)?(?:аккаунт|профиль|xbox)|"
    r"для\s+вашего\s+аккаунт\w*|помощь\s+в\s+покупке|"
    r"\bactivation\s+on\s+(?:my|our|your)\s+(?:microsoft\s+)?account\b|"
    r"\b(?:buy|purchase|acquire|redeem|activate)\s+(?:on|to)\s+(?:your|my|our|any)\s+(?:microsoft\s+)?account\b|"
    r"\b(?:for|to)\s+(?:absolutely\s+)?any\s+account\b|"
    r"\bnew\s+account\b"
    r")",
    re.IGNORECASE,
)

_DIGITAL_KEY_EXTRA_RE = re.compile(
    r"(?:"
    r"\bcd[\s\-]?keys?\b|\blicense\s+key\b|\bofficial\s+key\b|"
    r"лицензионн\w*\s+ключ\w*|ключ\s+активации|цифров\w*\s+(?:ключ|код)|"
    r"redeem\.microsoft\.com|microsoft\.com/redeem|xbox\.com/(?:[a-z]{2}-[a-z]{2}/)?redeem|"
    r"25[\s\-]*(?:digit\w*|char(?:acter)?s?|знач\w*|знак\w*|символ\w*)"
    r")",
    re.IGNORECASE,
)

_EXPLICIT_25DIGIT_PROOF_RE = re.compile(
    r"(?:"
    r"25[\s\-]*(?:digit\w*|char(?:acter)?s?|знач\w*|знак\w*|символ\w*)|"
    r"redeem\.microsoft\.com|microsoft\.com/redeem|xbox\.com/(?:[a-z]{2}-[a-z]{2}/)?redeem"
    r")",
    re.IGNORECASE,
)

_OPTION_EXTRA_TRAP_RE = re.compile(
    r"(?:\b2fa\b|резервн\w*\s+код|почт\w*|парол\w*|на\s+(?:ваш|свой)\s+аккаунт|активац\w*\s+на\s+аккаунт)",
    re.IGNORECASE,
)

CLASSIFICATION_CACHE_KEY = "WF_LLM_CLASSIFICATION_CACHE"
CLASSIFICATION_CACHE_TTL_DAYS = 14
CLASSIFICATION_CACHE_MAX_ENTRIES = 2500

_ALNUM_TOKEN_SPLIT_RE = re.compile(r"([a-z])(\d)", re.IGNORECASE)


def _has_digital_key_signal(text: str) -> bool:
    return bool(
        text and (_DIGITAL_KEY_SIGNAL_RE.search(text) or _DIGITAL_KEY_EXTRA_RE.search(text))
    )


def _strip_json_fences(raw_text: str) -> str:
    stripped = raw_text.strip()
    if stripped.startswith("```"):
        stripped = re.sub(r"^```(?:json)?\s*", "", stripped, flags=re.IGNORECASE)
        stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    """
    Parse JSON resiliently: strips markdown code fences first, then falls back
    to extracting the first balanced top-level ``{...}`` JSON object.
    """
    cleaned = _strip_json_fences(raw_text)
    try:
        loaded = json.loads(cleaned)
        if isinstance(loaded, dict):
            return loaded
    except ValueError:
        pass

    start = cleaned.find("{")
    while start != -1:
        depth = 0
        in_string = False
        escaped = False
        for idx in range(start, len(cleaned)):
            ch = cleaned[idx]
            if in_string:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_string = False
                continue
            if ch == '"':
                in_string = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    candidate = cleaned[start : idx + 1]
                    try:
                        loaded = json.loads(candidate)
                        if isinstance(loaded, dict):
                            return loaded
                    except ValueError:
                        break
        start = cleaned.find("{", start + 1)

    raise ValueError(f"Could not extract valid JSON object from LLM output: {cleaned[:120]!r}")


def _parse_utc_iso(raw_ts: Any) -> Optional[datetime]:
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    text = raw_ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_classification_cache_key(
    plati_id: int,
    listing_title: str,
    xbox_title: str = "",
    target_edition: str = "Standard",
) -> str:
    """Compute compact deterministic cache key ``f'{plati_id}:{title_hash}'``."""
    raw = (
        f"{listing_title.strip().lower()}|"
        f"{xbox_title.strip().lower()}|"
        f"{(target_edition or 'Standard').strip().lower()}"
    )
    title_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"{int(plati_id)}:{title_hash}"


def prune_classification_cache(
    cache: Optional[dict[str, Any]],
    *,
    now_utc: Optional[datetime] = None,
    ttl_days: int = CLASSIFICATION_CACHE_TTL_DAYS,
    max_entries: int = CLASSIFICATION_CACHE_MAX_ENTRIES,
) -> dict[str, dict[str, Any]]:
    """Drop expired (>14d) or malformed entries and bound total serialized size."""
    if not isinstance(cache, dict):
        return {}
    ref_now = now_utc or datetime.now(tz=timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    cutoff = ref_now - timedelta(days=max(1, int(ttl_days)))

    valid: list[tuple[datetime, str, dict[str, Any]]] = []
    for k, entry in cache.items():
        if not isinstance(k, str) or not isinstance(entry, dict):
            continue
        dt = _parse_utc_iso(entry.get("ts"))
        if dt is None or dt < cutoff:
            continue
        if entry.get("verdict") not in ("pass", "fail"):
            continue
        valid.append((dt, k, entry))

    valid.sort(key=lambda item: item[0], reverse=True)
    if len(valid) > max(1, int(max_entries)):
        valid = valid[: int(max_entries)]
    return {k: entry for _, k, entry in valid}


async def load_classification_cache(
    session: Optional[AsyncSession],
    *,
    now_utc: Optional[datetime] = None,
) -> dict[str, dict[str, Any]]:
    """Load and prune the 14-day Groq classification cache once per scan."""
    if session is None:
        return {}
    try:
        row = await session.get(SystemSetting, CLASSIFICATION_CACHE_KEY)
    except Exception as exc:
        logger.debug("Unable to load classification cache: {}", exc)
        return {}
    if row is None or not row.value:
        return {}
    try:
        parsed = json.loads(row.value)
    except ValueError:
        return {}
    return prune_classification_cache(parsed, now_utc=now_utc)


async def save_classification_cache(
    session: Optional[AsyncSession],
    cache: Optional[dict[str, Any]],
    *,
    now_utc: Optional[datetime] = None,
) -> None:
    """Persist the pruned 14-day Groq classification cache once at scan completion."""
    if session is None or cache is None:
        return
    pruned = prune_classification_cache(cache, now_utc=now_utc)
    serialized = json.dumps(pruned, ensure_ascii=False, separators=(",", ":"))
    existing = await session.get(SystemSetting, CLASSIFICATION_CACHE_KEY)
    if existing is None:
        session.add(SystemSetting(key=CLASSIFICATION_CACHE_KEY, value=serialized))
    else:
        existing.value = serialized


def _target_has_sequel_number(xbox_title: str) -> bool:
    tokens = _core_title_tokens(xbox_title)
    return any(tok.isdigit() or tok in _ROMAN_TO_DIGIT for tok in tokens)


def _unexpected_digits_layer2(xbox_title: str, listing_title: str) -> set[str]:
    """
    Compare sequel digits between ``xbox_title`` and ``listing_title``, allowing
    benign ``"1"`` on first-entry games (e.g., ``Red Dead Redemption 1``) ONLY
    when ``xbox_title`` has no sequel number.
    """
    game_tokens = _core_title_tokens(xbox_title)
    game_digits = {t for t in game_tokens if t.isdigit()}
    for tok in game_tokens:
        if tok in _ROMAN_TO_DIGIT:
            game_digits.add(_ROMAN_TO_DIGIT[tok])

    listing_prep = _clean_search_query(
        _PROMO_NUMBER_RE.sub(" ", _normalize_match_numbers(listing_title))
    ).lower()
    listing_no_key = re.sub(
        r"\b25[\s\-]*(?:digit\w*|знач\w*|знак\w*|символ\w*|char\w*)|\bxbox\s*360\b|\bxbox\s*one\b|\bp[123]\b",
        " ",
        listing_prep,
        flags=re.IGNORECASE,
    )
    listing_base = strip_edition_markers(listing_no_key)
    listing_base = re.sub(
        r"\b(?:xbox|series|key|code|us|usa|global|region|free|digital|edition)\b",
        " ",
        listing_base,
        flags=re.IGNORECASE,
    )
    listing_digits = {t for t in _WORD_RE.findall(listing_base) if t.isdigit()}
    unexpected = listing_digits - game_digits - {"25"}

    # Allow benign "1" ONLY when target game has no sequel number (e.g. Red Dead Redemption -> RDR 1)
    if not _target_has_sequel_number(xbox_title) and "1" in unexpected:
        unexpected = unexpected - {"1"}

    return unexpected


def _tokens_match_game_layer2(xbox_title: str, listing_title: str) -> tuple[bool, Optional[str]]:
    """Verify Layer 2 game identity & sequel alignment."""
    game_tokens = _core_title_tokens(xbox_title)
    if not game_tokens:
        return False, "empty_target_title"

    listing_clean = _clean_search_query(_normalize_match_numbers(listing_title)).lower()
    listing_split = _ALNUM_TOKEN_SPLIT_RE.sub(r"\1 \2", listing_clean)
    listing_tokens = set(_WORD_RE.findall(listing_clean)) | set(_WORD_RE.findall(listing_split))

    expanded = set(listing_tokens)
    for tok in listing_tokens:
        if tok in _ROMAN_TO_DIGIT:
            expanded.add(_ROMAN_TO_DIGIT[tok])
        elif tok in _DIGIT_TO_ROMAN:
            expanded.add(_DIGIT_TO_ROMAN[tok])
    if "gta" in expanded:
        expanded.update({"grand", "theft", "auto"})
    if "rdr" in expanded:
        expanded.update({"red", "dead", "redemption"})

    non_digit_tokens = [
        tok for tok in game_tokens if not tok.isdigit() and tok not in _ROMAN_TO_DIGIT
    ]
    if non_digit_tokens and not all(tok in expanded for tok in non_digit_tokens):
        return False, "title_mismatch"

    if _unexpected_digits_layer2(xbox_title, listing_title):
        return False, "wrong_sequel_digit"

    if not all(tok in expanded for tok in game_tokens):
        return False, "wrong_sequel_digit" if _target_has_sequel_number(xbox_title) else "title_mismatch"

    if _collection_title_has_foreign_qualifier(xbox_title, listing_title, game_tokens):
        return False, "foreign_collection_qualifier"

    return True, None


class GroqClassifierClient:
    """
    Rate-limited, timeout-bounded OpenAI-compatible JSON classifier for Groq
    (``{LLM_API_BASE_URL}/chat/completions`` using ``GROQ_CLASSIFIER_MODEL`` with
    automatic fallback to ``GROQ_CLASSIFIER_FALLBACK_MODEL``).
    """

    def __init__(
        self,
        httpx_client: Optional[httpx.AsyncClient] = None,
        *,
        api_base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        model: Optional[str] = None,
        fallback_model: Optional[str] = None,
        timeout_s: float = 12.0,
        max_concurrency: int = 2,
        min_delay_s: float = 0.35,
        retry_backoffs: tuple[float, ...] = (1.5, 3.0),
    ) -> None:
        self._client = httpx_client
        self._base_url = (api_base_url or settings.LLM_API_BASE_URL or "").strip().rstrip("/")
        self._api_key = (api_key if api_key is not None else (settings.LLM_API_KEY or "")).strip()
        self._model = (
            model
            or getattr(settings, "GROQ_CLASSIFIER_MODEL", None)
            or "llama-3.1-8b-instant"
        ).strip()
        self._fallback_model = (
            fallback_model
            or getattr(settings, "GROQ_CLASSIFIER_FALLBACK_MODEL", None)
            or "llama-3.3-70b-versatile"
        ).strip()
        self._timeout_s = float(timeout_s)
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._rate_lock = asyncio.Lock()
        self._min_delay_s = max(0.0, float(min_delay_s))
        self._retry_backoffs = tuple(max(0.0, float(d)) for d in retry_backoffs)
        self._last_ts = 0.0

    @property
    def is_configured(self) -> bool:
        return bool(self._base_url and self._api_key and self._model)

    async def _throttle(self) -> None:
        if self._min_delay_s <= 0:
            return
        async with self._rate_lock:
            now = time.monotonic()
            elapsed = now - self._last_ts
            if elapsed < self._min_delay_s:
                await asyncio.sleep(self._min_delay_s - elapsed)
            self._last_ts = time.monotonic()

    @staticmethod
    def _parse_retry_after(resp: httpx.Response, default_delay: float) -> float:
        raw = resp.headers.get("Retry-After")
        if raw:
            try:
                parsed = float(raw.strip())
                return min(max(0.0, parsed), 10.0)
            except ValueError:
                pass
        return default_delay

    async def _send_model_request(
        self,
        client: httpx.AsyncClient,
        *,
        endpoint: str,
        headers: dict[str, str],
        model_name: str,
        system_prompt: str,
        user_prompt: str,
        listing_id: int,
        use_response_format: bool,
    ) -> tuple[Optional[LLMClassificationResult], Optional[int], str]:
        payload: dict[str, Any] = {
            "model": model_name,
            "temperature": 0,
            "max_tokens": 350,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        if use_response_format:
            payload["response_format"] = {"type": "json_object"}

        max_attempts = 1 + len(self._retry_backoffs)
        resp: Optional[httpx.Response] = None
        for attempt in range(max_attempts):
            async with self._semaphore:
                await self._throttle()
                resp = await client.post(
                    endpoint,
                    headers=headers,
                    json=payload,
                    timeout=self._timeout_s,
                )
            if resp.status_code == 429 and attempt < len(self._retry_backoffs):
                delay = self._parse_retry_after(resp, self._retry_backoffs[attempt])
                logger.warning(
                    "Groq classifier HTTP 429 on model={} plati_id={}; retrying in {:.2f}s (attempt {}/{})",
                    model_name,
                    listing_id,
                    delay,
                    attempt + 1,
                    len(self._retry_backoffs),
                )
                if delay > 0:
                    await asyncio.sleep(delay)
                continue
            break

        assert resp is not None
        if resp.status_code != 200:
            return None, resp.status_code, (resp.text or "")[:300]

        data = resp.json()
        choices = data.get("choices") if isinstance(data, dict) else None
        if not isinstance(choices, list) or not choices:
            return None, 200, "missing_choices"
        msg = choices[0].get("message") if isinstance(choices[0], dict) else None
        content = msg.get("content") if isinstance(msg, dict) else None
        if not isinstance(content, str) or not content.strip():
            return None, 200, "empty_content"

        try:
            parsed_json = _extract_json_object(content)
            return LLMClassificationResult.model_validate(parsed_json), 200, ""
        except (ValueError, ValidationError, TypeError) as exc:
            return None, 200, f"json_parse_or_validation_failed: {exc}"

    async def classify(
        self,
        *,
        xbox_title: str,
        target_edition: str,
        xbox_us_price_usd: Decimal,
        listing: PlatiRawListing,
        anomaly_reasons: Sequence[str],
    ) -> Optional[LLMClassificationResult]:
        """
        Ask Groq LLM to classify an ambiguous or price-anomalous listing strictly
        into ``LLMClassificationResult``. Retries HTTP 429 with backoff, falls back
        to raw JSON extraction on ``json_validate_failed`` / HTTP 400, and falls
        back to ``GROQ_CLASSIFIER_FALLBACK_MODEL`` on model errors (Fail-Closed).
        """
        if not self.is_configured:
            return None

        endpoint = (
            self._base_url
            if self._base_url.endswith("/chat/completions")
            else f"{self._base_url}/chat/completions"
        )
        desc_snippet = _strip_html(listing.description)[:500]
        opt_snippet = (listing.options_text or "")[:250]

        system_prompt = (
            "You are a strict digital marketplace compliance and SKU classifier for Xbox games on Plati.market. "
            "Your ONLY job is to determine if a competitor listing is a genuine standalone 25-digit Xbox digital game key "
            "for the exact target Xbox game and edition (NOT an account, account activation, trading bot, service, rental, DLC, or currency). "
            "Respond ONLY with a valid JSON object matching this exact schema:\n"
            "{\n"
            '  "product_match": boolean,\n'
            '  "edition_match": boolean,\n'
            '  "platform_match": boolean,\n'
            '  "region_match": boolean,\n'
            '  "delivery_type": "key_25digit" | "account" | "activation" | "dlc" | "service_or_bot" | "unknown",\n'
            '  "confidence": number between 0.0 and 1.0,\n'
            '  "rejection_reason": string (empty if valid)\n'
            "}\n"
            "Rules:\n"
            "- For Xbox 25-digit keys, any region key (Argentina, Turkey, Colombia, Global, US) redeemable on a Microsoft account has region_match=true.\n"
            "- If the listing delivers an account login, asks for buyer's email/password, activates on seller/buyer account, is a trading bot/service, or is DLC/currency, set delivery_type accordingly (NOT key_25digit).\n"
            "- Do NOT calculate prices or profits."
        )
        user_prompt = (
            f"Target Xbox Game: {xbox_title}\n"
            f"Target Edition: {target_edition}\n"
            f"Target Xbox US Effective Price: ${xbox_us_price_usd:.2f}\n"
            f"--- Competitor Listing ---\n"
            f"Plati Product ID: {listing.product_id}\n"
            f"Title: {listing.title}\n"
            f"Price USD: ${listing.price_usd:.2f}\n"
            f"From Xbox Code Facet: {listing.from_xbox_code_facet}\n"
            f"Anomaly/Ambiguity Flags: {', '.join(anomaly_reasons) if anomaly_reasons else 'ambiguous_delivery'}\n"
            f"Options Text: {opt_snippet or 'None'}\n"
            f"Description Excerpt: {desc_snippet or 'None'}"
        )
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        models_to_try = [self._model]
        if self._fallback_model and self._fallback_model != self._model:
            models_to_try.append(self._fallback_model)

        owns_client = self._client is None
        client = self._client or httpx.AsyncClient(follow_redirects=True)
        try:
            for model_idx, model_name in enumerate(models_to_try):
                try:
                    res, status_code, err_text = await self._send_model_request(
                        client,
                        endpoint=endpoint,
                        headers=headers,
                        model_name=model_name,
                        system_prompt=system_prompt,
                        user_prompt=user_prompt,
                        listing_id=listing.product_id,
                        use_response_format=True,
                    )
                    if res is not None:
                        return res

                    err_low = err_text.lower()
                    should_retry_raw_json = (
                        status_code == 400
                        and (
                            "json_validate_failed" in err_low
                            or "response_format" in err_low
                            or "json" in err_low
                        )
                    ) or (status_code == 200 and "json_parse_or_validation_failed" in err_low)
                    if should_retry_raw_json:
                        logger.warning(
                            "Groq strict JSON failed on model={} plati_id={} (HTTP {}); retrying without response_format.",
                            model_name,
                            listing.product_id,
                            status_code,
                        )
                        res_raw, status_raw, err_raw = await self._send_model_request(
                            client,
                            endpoint=endpoint,
                            headers=headers,
                            model_name=model_name,
                            system_prompt=system_prompt,
                            user_prompt=user_prompt + "\nReturn ONLY raw JSON without markdown fences.",
                            listing_id=listing.product_id,
                            use_response_format=False,
                        )
                        if res_raw is not None:
                            return res_raw
                        status_code, err_text = status_raw, err_raw

                    logger.warning(
                        "Groq classifier HTTP {} on model={} plati_id={}: {}",
                        status_code,
                        model_name,
                        listing.product_id,
                        err_text[:200],
                    )
                    if model_idx + 1 < len(models_to_try):
                        logger.warning(
                            "Falling back Groq classifier model from {} to {} for plati_id={}",
                            model_name,
                            models_to_try[model_idx + 1],
                            listing.product_id,
                        )
                        continue
                except (httpx.HTTPError, ValueError, ValidationError, TypeError) as exc:
                    logger.warning(
                        "Groq classifier error on model={} plati_id={}: {}",
                        model_name,
                        listing.product_id,
                        exc,
                    )
                    if model_idx + 1 < len(models_to_try):
                        continue
            return None
        finally:
            if owns_client:
                await client.aclose()


class FourLayerClassifier:
    """
    4-Layer deterministic + Groq-fallback classifier for Plati competitor listings.
    """

    def __init__(
        self,
        *,
        llm_client: Optional[GroqClassifierClient] = None,
        use_llm: bool = True,
        max_llm_calls_per_candidate: int = 3,
        confidence_threshold: Optional[float] = None,
        classification_cache: Optional[dict[str, dict[str, Any]]] = None,
    ) -> None:
        self._llm = llm_client
        self._use_llm = bool(use_llm)
        self._max_llm_calls_per_candidate = max(0, int(max_llm_calls_per_candidate))
        self._confidence_threshold = (
            float(confidence_threshold)
            if confidence_threshold is not None
            else float(settings.WINNER_LLM_CONFIDENCE_THRESHOLD)
        )
        self._classification_cache = classification_cache

    @staticmethod
    def compute_peer_median_price(
        listing: PlatiRawListing,
        peers: Sequence[PlatiRawListing],
    ) -> Optional[Decimal]:
        peer_prices = [
            float(p.price_usd)
            for p in peers
            if p.product_id != listing.product_id and p.in_stock and p.price_usd > Decimal("0.00")
        ]
        if not peer_prices:
            return None
        return Decimal(f"{statistics.median(peer_prices):.2f}")

    def _classify_deterministic_layers_1_to_3(
        self,
        *,
        xbox_title: str,
        target_edition: str,
        listing: PlatiRawListing,
    ) -> tuple[bool, DeliveryType, Optional[str], Optional[str], bool]:
        """
        Execute Layers 1, 2, and 3 deterministically.

        Returns:
            ``(settled_pass, delivery_type, layer_failed, rejection_reason, is_ambiguous)``
        """
        # ---- Layer 1: Category / Facet + Stock + Own Seller ----
        if (
            settings.DIGISELLER_SELLER_ID > 0
            and listing.seller_id is not None
            and int(listing.seller_id) == int(settings.DIGISELLER_SELLER_ID)
        ):
            return False, "unknown", "layer1_facet_or_stock", "own_seller_listing", False

        if not listing.in_stock or listing.price_usd <= Decimal("0.00"):
            return False, "unknown", "layer1_facet_or_stock", "out_of_stock", False

        if listing.facet_label and _FACET_BAD_RE.search(listing.facet_label):
            return False, "unknown", "layer1_facet_or_stock", "bad_facet_category", False

        title_norm = listing.title.strip()
        if not title_norm:
            return False, "unknown", "layer1_facet_or_stock", "empty_title", False

        desc_norm = _strip_html(listing.description)
        opt_text = listing.options_text or ""

        # ---- Layer 3 Pre-Screen (Bots/Services, DLCs, Accounts, Activations) ----
        # Check bots/services first so "$3.63 FC27 Trader — trading bot" is tagged service_or_bot
        combined_title_desc = f"{title_norm} {desc_norm}".strip()
        desc_for_service = _OPTIONAL_UPSELL_SENTENCE_RE.sub(" ", desc_norm) if desc_norm else ""
        if (
            _SERVICE_OR_BOT_RE.search(title_norm)
            or _SERVICE_TITLE_RE.search(title_norm)
            or _SERVICE_OR_BOT_RE.search(desc_for_service)
        ):
            return (
                False,
                "service_or_bot",
                "layer3_delivery_type",
                "service_or_trading_bot",
                False,
            )

        norm_xbox = normalize_title_punctuation(xbox_title)
        norm_listing = normalize_title_punctuation(title_norm)
        target_has_dlc = bool(_DLC_OR_SUB_RE.search(norm_xbox))
        if not target_has_dlc and _DLC_OR_SUB_RE.search(norm_listing):
            return False, "dlc", "layer3_delivery_type", "dlc_or_expansion_in_title", False

        target_is_collection = bool(_COLLECTION_OR_BUNDLE_RE.search(norm_xbox))
        if desc_norm:
            if target_is_collection and _DESC_CURRENCY_OR_SUB_RE.search(desc_norm):
                return False, "dlc", "layer3_delivery_type", "currency_or_sub_in_description", False
            if not target_has_dlc and not target_is_collection and _DESC_DLC_OR_ADDON_RE.search(desc_norm):
                return False, "dlc", "layer3_delivery_type", "dlc_or_addon_in_description", False

        # Options credential / account-activation inspection (DiscountStore, Blvckgamer)
        if listing.options is not None:
            ser_opt, opt_err = _serialize_and_check_options(
                listing.options,
                target_edition=target_edition,
                match_edition=True,
            )
            if not opt_text:
                opt_text = ser_opt
            if opt_err == "rejected_options_credentials":
                return False, "account", "layer3_delivery_type", opt_err, False
            if opt_err == "rejected_options_account":
                return False, "activation", "layer3_delivery_type", opt_err, False
            if opt_err == "edition_mismatch":
                return False, "unknown", "layer2_identity_edition", opt_err, False
        elif opt_text:
            if _OPTION_CREDENTIAL_LABEL_RE.search(opt_text) and re.search(
                r"\b(?:email|pass(?:word)?|login)\b|логин|парол\w*", opt_text, re.IGNORECASE
            ):
                return (
                    False,
                    "account",
                    "layer3_delivery_type",
                    "rejected_options_credentials",
                    False,
                )
            if _OPTION_EXTRA_TRAP_RE.search(opt_text):
                if re.search(r"\b2fa\b|резервн\w*\s+код|почт\w*|парол\w*", opt_text, re.IGNORECASE):
                    return (
                        False,
                        "account",
                        "layer3_delivery_type",
                        "rejected_options_credentials",
                        False,
                    )
                return (
                    False,
                    "activation",
                    "layer3_delivery_type",
                    "rejected_options_account",
                    False,
                )
            if _OPTION_ACCOUNT_ACTIVATION_RE.search(opt_text):
                return (
                    False,
                    "activation",
                    "layer3_delivery_type",
                    "rejected_options_account",
                    False,
                )

        if opt_text and (
            _OPTION_ACCOUNT_ACTIVATION_RE.search(opt_text)
            or _OPTION_EXTRA_TRAP_RE.search(opt_text)
        ):
            return False, "activation", "layer3_delivery_type", "rejected_options_account", False

        # Title & sanitized description account vs activation detection
        if _STRICT_TITLE_REJECT_RE.search(title_norm):
            delivery: DeliveryType = (
                "activation" if _ACTIVATION_PHRASE_RE.search(title_norm) else "account"
            )
            return False, delivery, "layer3_delivery_type", f"rejected_title_{delivery}", False

        desc_sanitized = _SAFE_DESC_NEGATIONS_RE.sub(" ", desc_norm) if desc_norm else ""
        if desc_sanitized and _has_digital_key_signal(combined_title_desc):
            desc_sanitized = _BENIGN_HOME_FEATURE_RE.sub(" ", desc_sanitized)

        if _ACTIVATION_PHRASE_RE.search(title_norm) or (
            desc_sanitized and _ACTIVATION_PHRASE_RE.search(desc_sanitized)
        ):
            return False, "activation", "layer3_delivery_type", "account_activation_delivery", False

        if re.search(r"\bactivation\b|активац\w*", title_norm, re.IGNORECASE) and not _has_digital_key_signal(
            title_norm
        ):
            return False, "activation", "layer3_delivery_type", "activation_without_key_signal", False

        if desc_sanitized and (
            _STRICT_DESC_REJECT_RE.search(desc_sanitized)
            or _ACCOUNT_DESC_RE.search(desc_sanitized)
        ):
            return False, "account", "layer3_delivery_type", "account_or_shared_delivery", False

        # ---- Layer 2: Product Identity, Platform & Canonical Edition ----
        title_minus_game = _normalize_match_numbers(title_norm)
        for tok in _core_title_tokens(xbox_title):
            title_minus_game = re.sub(
                rf"\b{re.escape(tok)}\b", " ", title_minus_game, flags=re.IGNORECASE
            )

        title_for_platform = _NEGATED_PLATFORM_RE.sub(" ", title_minus_game)
        if _OTHER_PLATFORM_TITLE_RE.search(title_for_platform):
            reason = (
                "competing_platform_in_title"
                if _XBOX_PLATFORM_RE.search(title_norm)
                else "non_xbox_platform"
            )
            return False, "unknown", "layer2_identity_edition", reason, False

        if _BARE_HOME_RE.search(title_minus_game):
            return False, "account", "layer3_delivery_type", "rejected_home_keyword", False

        desc_confirms_xbox = bool(desc_norm and _XBOX_PLATFORM_RE.search(desc_norm))
        title_confirms_xbox = bool(_XBOX_PLATFORM_RE.search(title_norm))
        has_xbox_signal = bool(
            listing.from_xbox_code_facet or title_confirms_xbox or desc_confirms_xbox
        )
        if not has_xbox_signal:
            return (
                False,
                "unknown",
                "layer2_identity_edition",
                "missing_xbox_platform_signal",
                False,
            )

        tok_ok, tok_reason = _tokens_match_game_layer2(xbox_title, title_norm)
        if not tok_ok:
            return (
                False,
                "unknown",
                "layer2_identity_edition",
                tok_reason or "title_mismatch",
                False,
            )

        allow_bundle = bool(_COLLECTION_OR_BUNDLE_RE.search(norm_xbox))
        if not editions_match(target_edition, title_norm, allow_bundle=allow_bundle):
            return False, "unknown", "layer2_identity_edition", "edition_mismatch", False

        if desc_norm and detect_description_edition_conflict(target_edition, title_norm, desc_norm):
            return False, "unknown", "layer2_identity_edition", "description_edition_conflict", False

        # ---- Layer 3 Confirmation of 25-digit Key Signal ----
        has_key_signal = _has_digital_key_signal(combined_title_desc)
        if has_key_signal or listing.from_xbox_code_facet:
            return True, "key_25digit", None, None, False

        # Platform & game match, no disqualifier found, but delivery type isn't explicitly proven -> ambiguous!
        return False, "unknown", None, "ambiguous_delivery_type", True

    @staticmethod
    def _lookup_cached_verdict(
        cache: Optional[dict[str, dict[str, Any]]],
        *,
        cache_key: str,
        listing: PlatiRawListing,
        default_delivery: DeliveryType,
        is_ambiguous: bool,
        is_price_anomaly: bool,
        anomaly_reasons: list[str],
        ref_now: datetime,
    ) -> Optional[ClassificationVerdict]:
        if not cache:
            return None
        entry = cache.get(cache_key)
        if not isinstance(entry, dict):
            return None
        dt = _parse_utc_iso(entry.get("ts"))
        cutoff = ref_now - timedelta(days=CLASSIFICATION_CACHE_TTL_DAYS)
        if dt is None or dt < cutoff:
            return None
        verdict_val = entry.get("verdict")
        if verdict_val not in ("pass", "fail"):
            return None

        raw_delivery = entry.get("delivery_type")
        valid_deliveries = {
            "key_25digit",
            "account",
            "activation",
            "dlc",
            "service_or_bot",
            "unknown",
        }
        delivery: DeliveryType = (
            raw_delivery
            if isinstance(raw_delivery, str) and raw_delivery in valid_deliveries
            else ("key_25digit" if verdict_val == "pass" else default_delivery)
        )
        conf_raw = entry.get("confidence", 0.95 if verdict_val == "pass" else 0.0)
        try:
            confidence = float(conf_raw)
        except (TypeError, ValueError):
            confidence = 0.95 if verdict_val == "pass" else 0.0

        if verdict_val == "pass":
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=True,
                delivery_type=delivery,
                is_ambiguous=is_ambiguous,
                is_price_anomaly=is_price_anomaly,
                anomaly_reasons=anomaly_reasons,
                llm_invoked=False,
                confidence=confidence,
            )

        reason = str(entry.get("reason") or "cached_llm_reject")
        return ClassificationVerdict(
            product_id=listing.product_id,
            title=listing.title,
            seller_name=listing.seller_name,
            seller_id=listing.seller_id,
            price_usd=listing.price_usd,
            passed=False,
            delivery_type=delivery,
            layer_failed="layer4_llm_fail_closed",
            rejection_reason=reason,
            is_ambiguous=is_ambiguous,
            is_price_anomaly=is_price_anomaly,
            anomaly_reasons=anomaly_reasons,
            llm_invoked=False,
            confidence=confidence,
        )

    async def classify_listing(
        self,
        *,
        xbox_title: str,
        target_edition: str,
        xbox_us_effective_price: Decimal,
        listing: PlatiRawListing,
        peers: Sequence[PlatiRawListing] = (),
        llm_budget_remaining: int = 3,
        classification_cache: Optional[dict[str, dict[str, Any]]] = None,
        now_utc: Optional[datetime] = None,
    ) -> ClassificationVerdict:
        """Classify a single competitor listing across Layers 1–4."""
        ref_now = now_utc or datetime.now(tz=timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)

        (
            det_ok,
            det_delivery,
            layer_failed,
            det_reason,
            is_ambiguous,
        ) = self._classify_deterministic_layers_1_to_3(
            xbox_title=xbox_title,
            target_edition=target_edition,
            listing=listing,
        )

        # Hard deterministic rejection (Layers 1-3 settled it as invalid -> zero LLM calls)
        if not det_ok and not is_ambiguous:
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=False,
                delivery_type=det_delivery,
                layer_failed=layer_failed,
                rejection_reason=det_reason,
                is_ambiguous=False,
                is_price_anomaly=False,
                llm_invoked=False,
                confidence=1.0,
            )

        # ---- Layer 4: Price Anomaly Signal + Groq Structured JSON Fallback ----
        us_anomaly_reasons: list[str] = []
        peer_anomaly_reasons: list[str] = []
        if xbox_us_effective_price > Decimal("0.00"):
            us_cutoff = xbox_us_effective_price * Decimal("0.45")
            if listing.price_usd < us_cutoff:
                us_anomaly_reasons.append(
                    f"price ${listing.price_usd:.2f} < 45% of Xbox US (${xbox_us_effective_price:.2f})"
                )
            # Placeholder / anti-purchase prices (> 4x effective Xbox US price, e.g. $1,515.65)
            max_sane_price = max(xbox_us_effective_price * Decimal("4.00"), Decimal("250.00"))
            if listing.price_usd > max_sane_price:
                return ClassificationVerdict(
                    product_id=listing.product_id,
                    title=listing.title,
                    seller_name=listing.seller_name,
                    seller_id=listing.seller_id,
                    price_usd=listing.price_usd,
                    passed=False,
                    delivery_type=det_delivery,
                    layer_failed="layer4_placeholder_overprice",
                    rejection_reason=(
                        f"placeholder_overprice: ${listing.price_usd:.2f} > ${max_sane_price:.2f}"
                    ),
                    is_ambiguous=is_ambiguous,
                    is_price_anomaly=True,
                    anomaly_reasons=[
                        f"price ${listing.price_usd:.2f} > 4x Xbox US (${xbox_us_effective_price:.2f})"
                    ],
                    llm_invoked=False,
                    confidence=1.0,
                )

        peer_med = self.compute_peer_median_price(listing, peers)
        if peer_med is not None and peer_med > Decimal("0.00"):
            peer_cutoff = peer_med * Decimal("0.60")
            if listing.price_usd < peer_cutoff:
                peer_anomaly_reasons.append(
                    f"price ${listing.price_usd:.2f} < 60% of median peer (${peer_med:.2f})"
                )

        # Regional keys (e.g. Argentina/Turkey) explicitly stating 25-digit Microsoft redeem proof
        # and consistent with Plati peer pricing settle deterministically without burning a Groq call.
        combined_text = f"{listing.title} {_strip_html(listing.description)}".strip()
        explicit_25digit_proof = bool(_EXPLICIT_25DIGIT_PROOF_RE.search(combined_text))
        xbox_confirmed = bool(
            listing.from_xbox_code_facet or _XBOX_PLATFORM_RE.search(listing.title)
        )
        if (
            det_ok
            and not is_ambiguous
            and us_anomaly_reasons
            and not peer_anomaly_reasons
            and listing.price_usd >= Decimal("2.00")
            and xbox_confirmed
            and explicit_25digit_proof
        ):
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=True,
                delivery_type="key_25digit",
                is_ambiguous=False,
                is_price_anomaly=False,
                anomaly_reasons=[],
                llm_invoked=False,
                confidence=1.0,
            )

        anomaly_reasons = [*us_anomaly_reasons, *peer_anomaly_reasons]
        is_price_anomaly = bool(anomaly_reasons)

        # Deterministically settled key_25digit without ambiguity or price anomaly -> PASS
        if det_ok and not is_ambiguous and not is_price_anomaly:
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=True,
                delivery_type="key_25digit",
                is_ambiguous=False,
                is_price_anomaly=False,
                llm_invoked=False,
                confidence=1.0,
            )

        active_cache = (
            classification_cache
            if classification_cache is not None
            else self._classification_cache
        )
        cache_key = compute_classification_cache_key(
            listing.product_id,
            listing.title,
            xbox_title=xbox_title,
            target_edition=target_edition,
        )
        cached_verdict = self._lookup_cached_verdict(
            active_cache,
            cache_key=cache_key,
            listing=listing,
            default_delivery=det_delivery,
            is_ambiguous=is_ambiguous,
            is_price_anomaly=is_price_anomaly,
            anomaly_reasons=anomaly_reasons,
            ref_now=ref_now,
        )
        if cached_verdict is not None:
            return cached_verdict

        # Ambiguous OR Price-Anomalous -> MUST verify via Groq LLM (Fail-Closed)
        if is_ambiguous and det_reason:
            flag_reasons = [det_reason, *anomaly_reasons]
        else:
            flag_reasons = list(anomaly_reasons)

        if not self._use_llm or self._llm is None or not self._llm.is_configured or llm_budget_remaining <= 0:
            reason = (
                "llm_disabled_or_unconfigured_fail_closed"
                if (not self._use_llm or self._llm is None or not self._llm.is_configured)
                else "llm_budget_exhausted_fail_closed"
            )
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=False,
                delivery_type=det_delivery,
                layer_failed="layer4_llm_fail_closed",
                rejection_reason=f"{reason}: {'; '.join(flag_reasons)}",
                is_ambiguous=is_ambiguous,
                is_price_anomaly=is_price_anomaly,
                anomaly_reasons=anomaly_reasons,
                llm_invoked=False,
                confidence=0.0,
            )

        llm_res = await self._llm.classify(
            xbox_title=xbox_title,
            target_edition=target_edition,
            xbox_us_price_usd=xbox_us_effective_price,
            listing=listing,
            anomaly_reasons=flag_reasons,
        )
        if llm_res is None:
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=False,
                delivery_type=det_delivery,
                layer_failed="layer4_llm_fail_closed",
                rejection_reason=f"llm_request_or_parse_failed: {'; '.join(flag_reasons)}",
                is_ambiguous=is_ambiguous,
                is_price_anomaly=is_price_anomaly,
                anomaly_reasons=anomaly_reasons,
                llm_invoked=True,
                llm_result=None,
                confidence=0.0,
            )

        passes_llm = (
            llm_res.product_match
            and llm_res.edition_match
            and llm_res.platform_match
            and llm_res.region_match
            and llm_res.delivery_type == "key_25digit"
            and llm_res.confidence >= self._confidence_threshold
        )
        fail_parts: list[str] = []
        if not passes_llm:
            if llm_res.delivery_type != "key_25digit":
                fail_parts.append(f"delivery_type={llm_res.delivery_type}")
            if llm_res.confidence < self._confidence_threshold:
                fail_parts.append(
                    f"confidence={llm_res.confidence:.2f}<{self._confidence_threshold:.2f}"
                )
            if not llm_res.product_match:
                fail_parts.append("product_mismatch")
            if not llm_res.edition_match:
                fail_parts.append("edition_mismatch")
            if not llm_res.platform_match:
                fail_parts.append("platform_mismatch")
            if not llm_res.region_match:
                fail_parts.append("region_mismatch")
            if llm_res.rejection_reason:
                fail_parts.append(llm_res.rejection_reason)

        if active_cache is not None:
            active_cache[cache_key] = {
                "verdict": "pass" if passes_llm else "fail",
                "delivery_type": llm_res.delivery_type,
                "edition": target_edition,
                "confidence": round(float(llm_res.confidence), 4),
                "reason": "" if passes_llm else "; ".join(fail_parts),
                "ts": ref_now.isoformat(),
            }

        if not passes_llm:
            return ClassificationVerdict(
                product_id=listing.product_id,
                title=listing.title,
                seller_name=listing.seller_name,
                seller_id=listing.seller_id,
                price_usd=listing.price_usd,
                passed=False,
                delivery_type=llm_res.delivery_type,
                layer_failed="layer4_llm_fail_closed",
                rejection_reason="; ".join(fail_parts),
                is_ambiguous=is_ambiguous,
                is_price_anomaly=is_price_anomaly,
                anomaly_reasons=anomaly_reasons,
                llm_invoked=True,
                llm_result=llm_res,
                confidence=llm_res.confidence,
            )

        return ClassificationVerdict(
            product_id=listing.product_id,
            title=listing.title,
            seller_name=listing.seller_name,
            seller_id=listing.seller_id,
            price_usd=listing.price_usd,
            passed=True,
            delivery_type="key_25digit",
            is_ambiguous=is_ambiguous,
            is_price_anomaly=is_price_anomaly,
            anomaly_reasons=anomaly_reasons,
            llm_invoked=True,
            llm_result=llm_res,
            confidence=llm_res.confidence,
        )

    async def classify_batch(
        self,
        *,
        xbox_title: str,
        target_edition: str,
        xbox_us_effective_price: Decimal,
        listings: Sequence[PlatiRawListing],
        classification_cache: Optional[dict[str, dict[str, Any]]] = None,
        now_utc: Optional[datetime] = None,
    ) -> list[ClassificationVerdict]:
        """Classify all competitor listings for one candidate game, bounding LLM calls."""
        verdicts: list[ClassificationVerdict] = []
        llm_budget = self._max_llm_calls_per_candidate
        ordered = sorted(listings, key=lambda x: (x.price_usd, x.product_id))
        for item in ordered:
            verdict = await self.classify_listing(
                xbox_title=xbox_title,
                target_edition=target_edition,
                xbox_us_effective_price=xbox_us_effective_price,
                listing=item,
                peers=ordered,
                llm_budget_remaining=llm_budget,
                classification_cache=classification_cache,
                now_utc=now_utc,
            )
            if verdict.llm_invoked:
                llm_budget = max(0, llm_budget - 1)
            verdicts.append(verdict)
        return verdicts
