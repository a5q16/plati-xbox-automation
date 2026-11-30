"""
src/modules/market_scanner/plati_analyzer.py
============================================
Module A — Plati.market / Digiseller public competitor scanner.

Searches Digiseller's public catalog for a given Xbox US title, fetches full
USD pricing and seller/sales metadata via ``GET /api/products/{id}/data``,
applies strict Digital-Key-Only & exact-edition filtering, and returns the top
competitors sorted by price ascending.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, field
import html
import re
import xml.etree.ElementTree as ET
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Optional

import httpx
from loguru import logger

from src.core.config import settings
from src.core.schemas import CompetitorListing
from src.modules.market_scanner._editions import (
    editions_match,
    extract_edition,
    normalize_title_punctuation,
    strip_edition_markers,
)
from src.modules.market_scanner._http import RateLimitedHttpClient

PLATI_SEARCH_URL = "https://plati.io/api/search.ashx"
DIGISELLER_SEARCH_URL = PLATI_SEARCH_URL  # Backward-compatible alias
DIGISELLER_LIST_URL = "https://api.digiseller.ru/api/products/list"
DIGISELLER_PRODUCT_DATA_URL = "https://api.digiseller.ru/api/products/{product_id}/data"

_ROMAN_TO_DIGIT = {
    "i": "1",
    "ii": "2",
    "iii": "3",
    "iv": "4",
    "v": "5",
    "vi": "6",
    "vii": "7",
    "viii": "8",
    "ix": "9",
    "x": "10",
}

_TWO_DP = Decimal("0.01")
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WORD_RE = re.compile(r"[a-z0-9]+", re.IGNORECASE)

_STOPWORDS = frozenset({"the", "a", "an", "of", "and", "or", "for", "in", "on", "to", "with"})

# Positive signals
_XBOX_PLATFORM_RE = re.compile(r"xbox", re.IGNORECASE)
_DIGITAL_KEY_SIGNAL_RE = re.compile(
    r"(?:"
    r"\bkey\b|\bkeys\b|ключ\w*|(?:\b|\s)код(?:а|у|ом|е|ы)?(?=\b|\s|[.,!?:;)]|$)|"
    r"\bcode\b|25[\s\-]*(?:digit\w*|знач\w*|знак\w*|символ\w*|char\w*)|"
    r"\bredeem\b|цифров\w*\s+(?:ключ|код)"
    r")",
    re.IGNORECASE,
)

# Competing non-Xbox storefront tokens in listing title (checked outside game title)
_OTHER_PLATFORM_TITLE_RE = re.compile(
    r"(?:\bsteam\b|\bстим\b|\bps[345]\b|\bplaystation\b|\bpsn\b|\bnintendo\b|\bswitch\b|"
    r"\bepic(?:\s*games?)?\b|\begs\b|\brockstar\b|\bsocial\s*club\b|\buplay\b|\bubisoft\s*connect\b|"
    r"\bgog\b|\bbattle\.?net\b|\borigin\b|\bea\s*app\b|\bpc\s*only\b)",
    re.IGNORECASE,
)

# DLC / Cosmetic Packs / Currency / Subscription markers that must not match a base full game
_DLC_OR_SUB_RE = re.compile(
    r"(?:\bdlc\b|\badd-?ons?\b|\bexpansion\b|\bseason\s*pass\b|дополнени\w*|\bаддон\w*\b|сезонн\w*\s+пропуск|"
    r"\bcosmetic\w*\b|\bpacks?\b|\bupgrade\b|апгрейд|\bgame\s*pass\b|\bea\s*play\b|\bsubscription\b|подписк\w*|"
    r"\bpoints\b|\bcoins\b|\bcurrenc(?:y|ies)\b|\bcredits\b|\bv-?bucks\b|в-?бакс\w*|\bshark\s*(?:cash\s*)?card\b|"
    r"\btrial\b|\bsoundtrack\b|\bartbook\b|саундтрек)",
    re.IGNORECASE,
)

# Strictly rejected in title (unconditional)
# NOTE: Region/VPN words (Argentina, Turkey, Nigeria, Egypt, Brazil, India, VPN, etc.)
# are intentionally NOT rejected here. On Plati.market, buyers sort by "Cheap ones first"
# and all Xbox digital keys — US, Global, or VPN-activated Argentina/Turkey keys — compete
# in the same ranking. A cheap $16.90 key labelled "Argentina VPN" is the TRUE #1 competitor.
# We only hard-reject account-sharing, rent, offline, home, platform, and DLC-type listings.
_STRICT_TITLE_REJECT_RE = re.compile(
    r"(?:"
    r"аккаунт\w*|\bакк\b|покупка\s+на\s+аккаунт|покупка\s+на\s+(?:ваш|свой)|на\s+ваш\s+аккаунт|на\s+свой\s+аккаунт|"
    r"с\s+заходом|\baccounts?\b|\blogin\b|логин|пароль|вход\s+в\s+аккаунт|"
    r"аренда|\brent(?:al)?\b|\bshared\b|\bобщ(?:ий|ая|ее|ие|его|ему|им|ем|ей|ую|их|ими)\b|"
    r"\boffline\b|офф?лайн|\bp[123]\b|\bп[123]\b|"
    r"домашн\w*\s+(?:консол\w*|аккаунт\w*)|сделать\s+домашней"
    r")",
    re.IGNORECASE,
)
_REJECTED_TITLE_RE = _STRICT_TITLE_REJECT_RE

# Safe negations stripped before checking explicit credential/login/account-purchase phrases.
# Key listings commonly say "без входа в ваш аккаунт", "данные от аккаунта не нужны",
# "подарок за отзыв", "смена региона аккаунта", or "активация через VPN" and MUST stay valid.
_SAFE_DESC_NEGATIONS_RE = re.compile(
    r"(?:"
    r"без\s+(?:входа(?:\s+(?:в|на)\s+(?:ваш\s+|свой\s+)?аккаунт\w*)?|захода|"
    r"(?:передачи|предоставления)\s+(?:данных\s+от\s+)?аккаунт\w*|"
    r"данных\s+от\s+аккаунта|логин\w*\s+и\s+парол\w*|логин\w*|парол\w*)|"
    r"(?:данные\s+от\s+аккаунта|логин\s+и\s+пароль)\s+не\s+(?:нужны|требуются|присылать)|"
    r"не\s+(?:нужно|надо|требуется)\s+(?:передавать|предоставлять|давать|сообщать)\s+"
    r"(?:данные\s+от\s+аккаунта|логин(?:\s+и\s+пароль)?)|"
    r"не\s+(?:покупка\s+на\s+(?:ваш\s+|свой\s+)?аккаунт\w*|вход\s+(?:в|на)\s+(?:ваш\s+|свой\s+)?аккаунт\w*)|"
    r"\b(?:no|without)\s+(?:account\s+)?(?:login(?:\s+(?:and|or)\s+password)?|password|credentials)\b|"
    r"\bnot\s+(?:an?\s+)?account(?:\s+login)?\b|"
    r"\b(?:do\s+not|don't|never)\s+(?:need|require|provide|send|share|give)\s+"
    r"(?:your\s+)?(?:account\s+)?(?:login|password|credentials)\b"
    r")",
    re.IGNORECASE,
)

# Only reject descriptions that explicitly require buyer account credentials/login,
# account-purchase/sharing, rent, offline, or home-console sharing.
# Region changes, VPN activation, and bonus gifts ("подарок") are intentionally allowed.
_STRICT_DESC_REJECT_RE = re.compile(
    r"(?:"
    r"данные\s+от\s+(?:вашего\s+|своего\s+)?аккаунт\w*|"
    r"логин\s+и\s+пароль|"
    r"вход\s+(?:в|на)\s+(?:ваш\s+|свой\s+)?аккаунт\w*|"
    r"покупка\s+(?:игры\s+)?на\s+(?:ваш\s+|свой\s+)?аккаунт\w*|"
    r"покупка\s+на\s+(?:ваш|свой)\s+(?:профиль|xbox)|"
    r"с\s+заходом|"
    r"(?:выдача|передача|предоставление)\s+(?:данных\s+от\s+)?аккаунта|"
    r"общий\s+аккаунт|домашний\s+аккаунт|"
    r"\b(?:provide|send|give|share)\s+(?:us\s+)?(?:your\s+)?(?:account\s+)?(?:login|credentials|password)\b|"
    r"\blogin\s+and\s+password(?:\s+required)?\b|"
    r"\b(?:shared\s+account|account\s+login)\b|"
    r"\b(?:buy|purchase|acquire)\s+(?:on|to)\s+your\s+(?:microsoft\s+)?account\b|"
    r"аренда|\brent(?:al)?\b|\bshared\b|\bобщ(?:ий|ая|ее|ие)\b|\boffline\b|офф?лайн|"
    r"\bp[123]\b|\bп[123]\b|"
    r"\bhome\s+(?:console|xbox|account|activation|share|sharing)\b|\bmake\s+home\b|\bset\s+(?:as\s+)?home\b|"
    r"домашн\w*\s+консол\w*|сделать\s+домашней"
    r")",
    re.IGNORECASE,
)

_BARE_HOME_RE = re.compile(r"\bhome\b", re.IGNORECASE)

_SEARCH_PUNCT_RE = re.compile(r"(?<!\d),(?!\d)|[;!?()[\]{}\"]+")
_PAREN_XBOX_RE = re.compile(r"[\(\[]\s*xbox[^\]\)]*[\)\]]", re.IGNORECASE)
_SUBTITLE_NOISE_RE = re.compile(
    r"(?:"
    r"\bremastered\b|\bremaster\b|ремастер\w*|"
    r"\benhanced\b|\bnext[\s\-]*gen\b|\bcross[\s\-]*gen(?:\s+bundle)?\b|"
    r"\bfor\s+xbox(?:\s+one|\s+series\s*[xs])?\b|"
    r"\bxbox\s+series\s+x\s*[/|&]?\s*s\b|\bxbox\s+series\s+[xs]\b|\bxbox\s+one\b|"
    r"\bseries\s+x\s*[/|&]?\s*s\b|\bseries\s+xs\b"
    r")",
    re.IGNORECASE,
)
_PROMO_NUMBER_RE = re.compile(r"\b24\s*/\s*7\b|\b100\s*%", re.IGNORECASE)


def _strip_html(raw: Optional[str]) -> str:
    """Convert HTML description markup to clean plain text."""
    if not raw:
        return ""
    text = html.unescape(raw)
    text = _HTML_TAG_RE.sub(" ", text)
    return re.sub(r"\s+", " ", text).strip()


def _clean_search_query(title: str) -> str:
    """Normalize an Xbox Store game title (colons & punctuation -> spaces) for Digiseller search."""
    cleaned = title.replace("™", "").replace("®", "").replace("©", "")
    cleaned = normalize_title_punctuation(cleaned)
    cleaned = _SEARCH_PUNCT_RE.sub(" ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def _strip_subtitle_and_edition_noise(title: str) -> str:
    """Strip edition markers and platform/remaster subtitle noise to isolate the base game title."""
    cleaned = _PAREN_XBOX_RE.sub(" ", title)
    cleaned = _clean_search_query(cleaned)
    cleaned = strip_edition_markers(cleaned)
    cleaned = _SUBTITLE_NOISE_RE.sub(" ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def _build_search_query(game_title: str) -> str:
    """
    Extract a clean base game search query for ``plati.io/api/search.ashx``.

    Strips colons/dashes, edition markers, and subtitle/remaster/platform noise
    without appending ``"xbox"`` (e.g. ``"The Witcher 3: Wild Hunt — Remastered"``
    -> ``"The Witcher 3 Wild Hunt"``, ``"Red Dead Redemption 2: Ultimate Edition"``
    -> ``"Red Dead Redemption 2"``).
    """
    base = _strip_subtitle_and_edition_noise(game_title)
    if base:
        return base
    fallback = _clean_search_query(game_title)
    return fallback or game_title.strip()


def _to_decimal_2dp(value: Any) -> Optional[Decimal]:
    """Convert raw numeric/string API price to rounded 2dp Decimal."""
    if value is None or value == "":
        return None
    try:
        dec = Decimal(str(value).replace(",", ".").strip())
    except (InvalidOperation, ValueError):
        return None
    return dec.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(float(str(value).strip()))
    except (ValueError, TypeError):
        return default


def _extract_price_usd(product: dict[str, Any]) -> Optional[Decimal]:
    """
    Extract USD price from Digiseller /products/{id}/data or search payload.

    Matches real Digiseller schema where ``prices`` is a dict containing
    ``default`` and ``initial`` currency maps (e.g. ``prices.default.USD``),
    alongside top-level ``price`` + ``currency="USD"``.
    """
    prices = product.get("prices")
    if isinstance(prices, dict):
        for bucket in ("default", "initial"):
            sub = prices.get(bucket)
            if isinstance(sub, dict) and sub.get("USD") is not None:
                return _to_decimal_2dp(sub["USD"])
        if prices.get("USD") is not None:
            return _to_decimal_2dp(prices["USD"])
    elif isinstance(prices, list):
        for entry in prices:
            if isinstance(entry, dict) and str(entry.get("currency") or "").upper() == "USD":
                return _to_decimal_2dp(entry.get("price"))

    if product.get("price_usd") not in (None, ""):
        return _to_decimal_2dp(product.get("price_usd"))

    currency = str(product.get("currency") or "").upper()
    if currency == "USD" and product.get("price") not in (None, ""):
        return _to_decimal_2dp(product.get("price"))

    if product.get("price") not in (None, "") and not currency:
        return _to_decimal_2dp(product.get("price"))

    return None


def _normalize_match_numbers(text: str) -> str:
    """Collapse thousand separators (e.g. '40,000', '40.000', '40 000' -> '40000')."""
    normalized = re.sub(r"(?<=\d)[,.](?=\d{3}(?!\d))", "", text)
    return re.sub(r"\b(\d{1,3})\s+(000)\b", r"\1\2", normalized)


def _core_title_tokens(title: str) -> list[str]:
    """Extract core alphanumeric words of the base game title (without edition/symbols)."""
    base = _strip_subtitle_and_edition_noise(_normalize_match_numbers(title)).lower()
    tokens = _WORD_RE.findall(base)
    meaningful = [t for t in tokens if t not in _STOPWORDS]
    return meaningful if meaningful else tokens


def _titles_match_game(xbox_title: str, listing_title: str) -> bool:
    """
    Verify listing_title corresponds to xbox_title (and isn't a different sequel or DLC).
    """
    game_tokens = _core_title_tokens(xbox_title)
    if not game_tokens:
        return False

    listing_clean = _clean_search_query(_normalize_match_numbers(listing_title)).lower()
    listing_tokens = set(_WORD_RE.findall(listing_clean))

    if not all(tok in listing_tokens for tok in game_tokens):
        return False

    # Guard against sequel number mismatches (e.g. searching "Forza Horizon" matching "Forza Horizon 4")
    # Ignore key-format numbers ("25" in "25 digit"), promo numbers ("24/7", "100%"), and console markers.
    game_digits = {t for t in game_tokens if t.isdigit()}
    for tok in game_tokens:
        if tok in _ROMAN_TO_DIGIT:
            game_digits.add(_ROMAN_TO_DIGIT[tok])
    listing_digit_prep = _clean_search_query(
        _PROMO_NUMBER_RE.sub(" ", _normalize_match_numbers(listing_title))
    ).lower()
    listing_no_key_nums = re.sub(
        r"\b25[\s\-]*(?:digit\w*|знач\w*|знак\w*|символ\w*|char\w*)|\bxbox\s*360\b|\bxbox\s*one\b|\bp[123]\b",
        " ",
        listing_digit_prep,
        flags=re.IGNORECASE,
    )
    listing_base_no_ed = strip_edition_markers(listing_no_key_nums)
    # Remove platform/key/region suffixes to inspect the remaining game digits
    listing_base_no_ed = re.sub(
        r"\b(?:xbox|series|key|code|us|usa|global|region|free|digital|edition)\b",
        " ",
        listing_base_no_ed,
        flags=re.IGNORECASE,
    )
    listing_digits = {t for t in _WORD_RE.findall(listing_base_no_ed) if t.isdigit()}
    unexpected_digits = listing_digits - game_digits - {"25"}
    if unexpected_digits:
        # Reject unlisted sequel numbers (e.g. "Forza Horizon 4" when searching "Forza Horizon")
        return False

    # Reject DLC / subscription listings when the Xbox game itself is not a DLC/sub
    norm_listing = normalize_title_punctuation(listing_title)
    norm_xbox = normalize_title_punctuation(xbox_title)
    if _DLC_OR_SUB_RE.search(norm_listing) and not _DLC_OR_SUB_RE.search(norm_xbox):
        return False

    return True


@dataclass
class CompetitorScanStats:
    """Diagnostic counters from one Plati/Digiseller competitor scan."""

    raw_candidates: int = 0
    prefilter_rejected: int = 0
    detail_fetched: int = 0
    detail_unavailable_or_unparsed: int = 0
    detail_rejected: int = 0
    valid_total: int = 0
    rejection_reasons: Counter[str] = field(default_factory=Counter)

    @property
    def total_filtered_out(self) -> int:
        return self.prefilter_rejected + self.detail_rejected


def _check_title_identity_and_blacklist(
    *,
    xbox_title: str,
    xbox_edition: Optional[str],
    listing_title: str,
    seller_id: Optional[int],
    match_edition: bool = True,
) -> tuple[bool, Optional[str]]:
    """
    Shared checks on seller ID, platform, title blacklist, game match, and edition.
    Used by both the search pre-filter and full /data validator.
    """
    if (
        settings.DIGISELLER_SELLER_ID > 0
        and seller_id is not None
        and seller_id == settings.DIGISELLER_SELLER_ID
    ):
        return False, "own_seller_listing"

    title_norm = listing_title.strip()
    if not title_norm:
        return False, "empty_title"

    title_minus_game = _normalize_match_numbers(title_norm)
    for tok in _core_title_tokens(xbox_title):
        title_minus_game = re.sub(rf"\b{re.escape(tok)}\b", " ", title_minus_game, flags=re.IGNORECASE)

    if _OTHER_PLATFORM_TITLE_RE.search(title_minus_game):
        reason = "competing_platform_in_title" if _XBOX_PLATFORM_RE.search(title_norm) else "non_xbox_platform"
        return False, reason

    if _STRICT_TITLE_REJECT_RE.search(title_norm):
        return False, "rejected_title_keyword"

    if _BARE_HOME_RE.search(title_minus_game):
        return False, "rejected_home_keyword"

    # VPN/region keywords (Argentina, Turkey, VPN, etc.) in title are allowed:
    # all 25-digit Xbox keys compete directly in Plati.market's cheapest-first ranking.

    if not _XBOX_PLATFORM_RE.search(title_norm):
        return False, "missing_xbox_platform_signal"

    if not _titles_match_game(xbox_title, title_norm):
        return False, "title_or_dlc_mismatch"

    if match_edition:
        target_edition = xbox_edition or extract_edition(xbox_title)
        if not editions_match(target_edition, title_norm):
            return False, "edition_mismatch"

    return True, None


def is_valid_xbox_key_listing(
    *,
    xbox_title: str,
    xbox_edition: Optional[str],
    listing_title: str,
    listing_description: str = "",
    seller_id: Optional[int] = None,
    match_edition: bool = True,
) -> tuple[bool, Optional[str]]:
    """
    Apply strict filtering rules to decide if a Plati/Digiseller listing is a
    genuine 25-digit Xbox digital key (any region/VPN) matching the target game & edition.

    Returns:
        ``(True, None)`` if valid, else ``(False, rejection_reason)``.
    """
    ok, reason = _check_title_identity_and_blacklist(
        xbox_title=xbox_title,
        xbox_edition=xbox_edition,
        listing_title=listing_title,
        seller_id=seller_id,
        match_edition=match_edition,
    )
    if not ok:
        return False, reason

    title_norm = listing_title.strip()
    desc_norm = _strip_html(listing_description)
    combined_text = f"{title_norm} {desc_norm}".strip()

    if desc_norm:
        desc_sanitized = _SAFE_DESC_NEGATIONS_RE.sub(" ", desc_norm)
        if _STRICT_DESC_REJECT_RE.search(desc_sanitized):
            return False, "rejected_description_keyword"
        # Bonus gifts ("подарок"), VPN activation, and region change instructions are allowed.

    if not _DIGITAL_KEY_SIGNAL_RE.search(combined_text):
        return False, "missing_digital_key_signal"

    return True, None


def _parse_search_response(response: httpx.Response) -> list[dict[str, Any]]:
    """Parse Digiseller search results from JSON or legacy XML response."""
    content_type = response.headers.get("content-type", "").lower()
    raw_text = response.text.strip()

    if "xml" in content_type or raw_text.startswith("<"):
        try:
            root = ET.fromstring(raw_text)
        except ET.ParseError:
            return []
        items: list[dict[str, Any]] = []
        for elem in root.findall(".//product") + root.findall(".//row"):
            row = {child.tag: (child.text or "").strip() for child in elem}
            if row.get("id"):
                items.append(row)
        return items

    payload = response.json()
    if not isinstance(payload, dict):
        return []
    for key in ("products", "product", "rows", "items"):
        val = payload.get(key)
        if isinstance(val, list):
            return [item for item in val if isinstance(item, dict)]
    return []


def parse_product_data_payload(data: dict[str, Any]) -> Optional[dict[str, Any]]:
    """
    Normalize ``GET /api/products/{id}/data`` payload into clean candidate dict.
    Returns None if unavailable or lacking a valid positive USD price.
    """
    if not isinstance(data, dict):
        return None
    if data.get("retval") not in (None, 0, "0"):
        return None

    prod = data.get("product") if isinstance(data.get("product"), dict) else data
    product_id = _to_int(prod.get("id"), default=0)
    if product_id <= 0:
        return None

    # Exclude disabled / out-of-stock listings
    if prod.get("is_available") in (0, "0", False):
        return None
    if prod.get("in_stock") in (0, "0", False):
        return None

    price_usd = _extract_price_usd(prod)
    if price_usd is None or price_usd <= Decimal("0.00"):
        return None

    title = html.unescape(str(prod.get("name") or prod.get("title") or "")).strip()
    if not title:
        return None

    stats = prod.get("statistics") if isinstance(prod.get("statistics"), dict) else {}
    raw_sales = (
        stats.get("sales")
        if stats.get("sales") is not None
        else (
            stats.get("sells")
            if stats.get("sells") is not None
            else (prod.get("sales_count") if prod.get("sales_count") is not None else prod.get("cnt_sell"))
        )
    )
    sales_count = _to_int(raw_sales, default=0)
    positive_reviews = _to_int(
        stats.get("good_reviews")
        if stats.get("good_reviews") is not None
        else (
            stats.get("good_responses")
            if stats.get("good_responses") is not None
            else (prod.get("good_responses") or prod.get("positive_reviews") or prod.get("good_reviews"))
        ),
        default=0,
    )

    seller = prod.get("seller") if isinstance(prod.get("seller"), dict) else {}
    seller_name = str(seller.get("name") or prod.get("seller_name") or "").strip()
    raw_seller_id = seller.get("id") or prod.get("id_seller") or prod.get("seller_id")
    seller_id = _to_int(raw_seller_id, default=0) or None

    category = prod.get("category") if isinstance(prod.get("category"), dict) else {}
    raw_cat_id = category.get("id") if category.get("id") is not None else prod.get("category_id")
    if raw_cat_id is None and isinstance(prod.get("breadcrumbs"), list) and prod["breadcrumbs"]:
        last_crumb = prod["breadcrumbs"][-1]
        if isinstance(last_crumb, dict):
            raw_cat_id = last_crumb.get("id")
    category_id = _to_int(raw_cat_id, default=0) if raw_cat_id is not None else None
    raw_section_id = prod.get("section_id")
    section_id = _to_int(raw_section_id, default=0) if raw_section_id is not None else None

    desc_parts = [str(prod.get("info") or ""), str(prod.get("add_info") or "")]
    description = " ".join(part for part in desc_parts if part).strip()

    return {
        "product_id": product_id,
        "title": title,
        "price_usd": price_usd,
        "sales_count": sales_count,
        "positive_reviews": positive_reviews,
        "seller_name": seller_name,
        "seller_id": seller_id,
        "category_id": category_id,
        "section_id": section_id,
        "description": description,
    }


def _prefilter_search_item(
    item: dict[str, Any],
    *,
    xbox_title: str,
    target_edition: Optional[str],
    match_edition: bool,
) -> tuple[bool, Optional[str]]:
    """
    Pre-filter one raw ``search.ashx`` candidate using all available title variants
    before issuing any ``/data`` detail HTTP requests.
    """
    cand_seller_id = _to_int(item.get("id_seller") or item.get("seller_id"), default=0) or None
    if (
        settings.DIGISELLER_SELLER_ID > 0
        and cand_seller_id is not None
        and cand_seller_id == settings.DIGISELLER_SELLER_ID
    ):
        return False, "own_seller_listing"

    raw_titles: list[str] = []
    for key in ("name_eng", "name", "title"):
        val = html.unescape(str(item.get(key) or "")).strip()
        if val and val not in raw_titles:
            raw_titles.append(val)

    if not raw_titles:
        return False, "empty_title"

    if len(raw_titles) == 1:
        return _check_title_identity_and_blacklist(
            xbox_title=xbox_title,
            xbox_edition=target_edition,
            listing_title=raw_titles[0],
            seller_id=cand_seller_id,
            match_edition=match_edition,
        )

    norm_xbox = normalize_title_punctuation(xbox_title)
    target_has_dlc = bool(_DLC_OR_SUB_RE.search(norm_xbox))
    hard_reject_reasons = {
        "own_seller_listing",
        "empty_title",
        "competing_platform_in_title",
        "non_xbox_platform",
        "rejected_title_keyword",
        "rejected_home_keyword",
        "edition_mismatch",
    }

    any_matched = False
    first_reason: Optional[str] = None
    for cand_title in raw_titles:
        if not target_has_dlc and _DLC_OR_SUB_RE.search(normalize_title_punctuation(cand_title)):
            return False, "title_or_dlc_mismatch"

        ok, reason = _check_title_identity_and_blacklist(
            xbox_title=xbox_title,
            xbox_edition=target_edition,
            listing_title=cand_title,
            seller_id=cand_seller_id,
            match_edition=match_edition,
        )
        if ok:
            any_matched = True
        else:
            if reason in hard_reject_reasons:
                return False, reason
            if first_reason is None:
                first_reason = reason

    if any_matched:
        return True, None
    return False, first_reason or "prefilter_rejected"


class PlatiAnalyzer:
    """Async Plati.market / Digiseller public competitor scanner."""

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        search_rows: int = 500,
        max_detail_fetches: int = 10,
        top_n: int = 5,
        max_concurrency: int = 8,
        min_delay_s: float = 0.05,
        max_retries: int = 1,
        base_backoff_s: float = 0.5,
        timeout_s: float = 8.0,
    ) -> None:
        self._http = RateLimitedHttpClient(
            httpx_client,
            max_concurrency=max_concurrency,
            min_delay_s=min_delay_s,
            max_retries=max_retries,
            base_backoff_s=base_backoff_s,
            timeout_s=timeout_s,
        )
        self._search_rows = max(1, search_rows)
        self._max_detail_fetches = max(1, max_detail_fetches)
        self._top_n = max(1, top_n)

    async def _search_raw_candidates(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        category_id: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """Query Plati.market public search endpoint for a base game title sorted by price."""
        del edition  # API query uses stripped base title; canonical edition is enforced in pre-filter
        query = _build_search_query(game_title)

        params: dict[str, Any] = {
            "query": query,
            "currency": "USD",
            "order": "price",
            "pagesize": max(self._search_rows, 500),
            "pagenum": 1,
            "response": "json",
        }
        if category_id is not None:
            params["category_id"] = category_id

        response = await self._http.get(
            PLATI_SEARCH_URL,
            params=params,
            headers={"Accept": "application/json"},
        )
        return _parse_search_response(response)

    async def _fetch_product_data(self, product_id: int) -> Optional[dict[str, Any]]:
        """Fetch detailed USD info via ``GET /api/products/{id}/data``."""
        url = DIGISELLER_PRODUCT_DATA_URL.format(product_id=product_id)
        try:
            response = await self._http.get(
                url,
                params={"currency": "USD", "lang": "en-US"},
                headers={"Accept": "application/json"},
            )
            return parse_product_data_payload(response.json())
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning(
                "Failed to fetch Digiseller product {pid} data: {err}",
                pid=product_id,
                err=str(exc),
            )
            return None

    async def find_key_competitors(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        category_id: Optional[int] = None,
        limit: Optional[int] = None,
        match_edition: bool = True,
    ) -> list[CompetitorListing]:
        """
        Search Plati/Digiseller for ``game_title``, filter strictly to valid
        25-digit Xbox digital keys matching ``edition``, hydrate USD details,
        and return top N (default 5) sorted by ``price_usd`` ascending.
        """
        listings, _ = await self.find_key_competitors_with_stats(
            game_title,
            edition=edition,
            category_id=category_id,
            limit=limit,
            match_edition=match_edition,
        )
        return listings

    async def find_key_competitors_with_stats(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        category_id: Optional[int] = None,
        limit: Optional[int] = None,
        match_edition: bool = True,
    ) -> tuple[list[CompetitorListing], CompetitorScanStats]:
        """
        Same as ``find_key_competitors`` but also returns ``CompetitorScanStats``
        counting raw results and filtered-out non-key / region / edition listings.
        """
        top_limit = limit if limit is not None else self._top_n
        stats = CompetitorScanStats()
        raw_candidates = await self._search_raw_candidates(
            game_title,
            edition=edition if match_edition else None,
            category_id=category_id,
        )
        stats.raw_candidates = len(raw_candidates)
        if not raw_candidates:
            return [], stats

        target_edition = edition or extract_edition(game_title)

        # First-pass title/edition pre-filter before issuing /data detail requests
        prefiltered: list[tuple[Decimal, int]] = []
        seen_ids: set[int] = set()
        for item in raw_candidates:
            pid = _to_int(item.get("id"), default=0)
            if pid <= 0 or pid in seen_ids:
                continue
            if item.get("is_available") in (0, "0", False) or item.get("in_stock") in (
                0,
                "0",
                False,
            ):
                stats.prefilter_rejected += 1
                stats.rejection_reasons["out_of_stock"] += 1
                continue

            ok, reason = _prefilter_search_item(
                item,
                xbox_title=game_title,
                target_edition=target_edition,
                match_edition=match_edition,
            )
            if not ok:
                stats.prefilter_rejected += 1
                stats.rejection_reasons[reason or "prefilter_rejected"] += 1
                cand_title = html.unescape(
                    str(item.get("name_eng") or item.get("name") or item.get("title") or "")
                ).strip()
                logger.debug(
                    "Pre-filtered candidate {pid} ({title}): {reason}",
                    pid=pid,
                    title=cand_title,
                    reason=reason,
                )
                continue

            seen_ids.add(pid)
            est_price = _extract_price_usd(item)
            if est_price is None or est_price <= Decimal("0.00"):
                est_price = Decimal("999999.00")
            prefiltered.append((est_price, pid))

        if not prefiltered:
            return [], stats

        # Sort ALL matching candidates by search.ashx USD price ASC first, then hydrate
        # top 10 cheapest candidates (stopping early once 3 valid keys are confirmed).
        prefiltered.sort(key=lambda pair: (pair[0], pair[1]))
        candidate_ids = [pid for _, pid in prefiltered[: self._max_detail_fetches]]

        valid_listings: list[CompetitorListing] = []
        early_exit_target = 3
        idx = 0
        while idx < len(candidate_ids) and len(valid_listings) < early_exit_target:
            batch_size = early_exit_target - len(valid_listings)
            batch_ids = candidate_ids[idx : idx + batch_size]
            idx += len(batch_ids)
            stats.detail_fetched += len(batch_ids)

            details_list = await asyncio.gather(
                *(self._fetch_product_data(pid) for pid in batch_ids)
            )

            for details in details_list:
                if details is None:
                    stats.detail_unavailable_or_unparsed += 1
                    continue

                ok, reason = is_valid_xbox_key_listing(
                    xbox_title=game_title,
                    xbox_edition=target_edition,
                    listing_title=details["title"],
                    listing_description=details["description"],
                    seller_id=details["seller_id"],
                    match_edition=match_edition,
                )
                if not ok:
                    stats.detail_rejected += 1
                    stats.rejection_reasons[reason or "detail_rejected"] += 1
                    logger.debug(
                        "Filtered candidate {pid} ({title}) after /data check: {reason}",
                        pid=details["product_id"],
                        title=details["title"],
                        reason=reason,
                    )
                    continue

                valid_listings.append(
                    CompetitorListing(
                        product_id=details["product_id"],
                        title=details["title"],
                        price_usd=details["price_usd"],
                        sales_count=details["sales_count"],
                        positive_reviews=details["positive_reviews"],
                        seller_name=details["seller_name"],
                        seller_id=details["seller_id"],
                        category_id=details["category_id"],
                        section_id=details["section_id"],
                        edition=extract_edition(details["title"]),
                    )
                )
                if len(valid_listings) >= early_exit_target:
                    break

        stats.valid_total = len(valid_listings)
        valid_listings.sort(key=lambda item: (item.price_usd, -item.sales_count))
        return valid_listings[:top_limit], stats


# ------------------------------------------------------------------ #
#  Module-level convenience functions                                  #
# ------------------------------------------------------------------ #


async def search_competitors(
    game_title: str,
    *,
    edition: Optional[str] = None,
    category_id: Optional[int] = None,
    limit: int = 5,
    httpx_client: Optional[httpx.AsyncClient] = None,
) -> list[CompetitorListing]:
    """Convenience wrapper around ``PlatiAnalyzer.find_key_competitors``."""
    if httpx_client is not None:
        analyzer = PlatiAnalyzer(httpx_client, top_n=limit)
        return await analyzer.find_key_competitors(
            game_title, edition=edition, category_id=category_id, limit=limit
        )

    async with httpx.AsyncClient(
        headers={"Accept": "application/json", "User-Agent": "PlatiAnalyzer/1.0"},
        follow_redirects=True,
    ) as managed_client:
        analyzer = PlatiAnalyzer(managed_client, top_n=limit)
        return await analyzer.find_key_competitors(
            game_title, edition=edition, category_id=category_id, limit=limit
        )
