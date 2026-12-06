"""
src/modules/market_scanner/plati_analyzer.py
============================================
Module A — Plati.market / Digiseller public competitor scanner (Option C Hybrid).

Discovery pipeline:
  1. Resolve canonical Plati game via ``GET https://plati.market/api/suggest.ashx``
     -> fetch ``/games/product/{ID_CB}`` Xbox Code facets (``id_c``) -> query
     ``GET /asp/block_goods_category_2.asp?sort=price&curr=USD``.
  2. Run parallel / fallback discovery via Plati's ElasticSearch Cataloguer
     (``GET https://api.digiseller.com/api/cataloguer/front/products`` filtered
     by Xbox platform attribute ``37799-80935``, sorted by ``price-asc``).
  3. Merge & pre-filter candidates, batch pre-hydrate top survivors in ONE public
     ``POST https://api.digiseller.ru/api/products/list2`` call (filtering out
     OOS and description-level non-key/DLC listings before ``/data`` fetches).
  4. Pace-hydrate remaining top candidates via ``GET /api/products/{id}/data``
     (with retry on ``retval=5`` throttling) to inspect ``options`` and confirm
     USD pricing, strict Digital-Key-Only & exact-edition alignment.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
import html
import re
from typing import Any, Optional, Sequence
import xml.etree.ElementTree as ET

import httpx
from loguru import logger

from src.core.config import settings
from src.core.schemas import CompetitorListing
from src.modules.market_scanner._editions import (
    detect_description_edition_conflict,
    editions_match,
    extract_all_editions,
    extract_edition,
    normalize_title_punctuation,
    strip_edition_markers,
)
from src.modules.market_scanner._http import RateLimitedHttpClient

PLATI_SUGGEST_URL = "https://plati.market/api/suggest.ashx"
PLATI_GAME_PAGE_URL = "https://plati.market/games/product/{id_cb}"
PLATI_GAME_BLOCK_URL = "https://plati.market/asp/block_goods_category_2.asp"
PLATI_CATALOGUER_PRODUCTS_URL = "https://api.digiseller.com/api/cataloguer/front/products"
PLATI_SEARCH_URL = "https://plati.io/api/search.ashx"  # Retained for module export compatibility
DIGISELLER_SEARCH_URL = PLATI_SEARCH_URL
DIGISELLER_LIST_URL = "https://api.digiseller.ru/api/products/list"
DIGISELLER_LIST2_URL = "https://api.digiseller.ru/api/products/list2"
DIGISELLER_PRODUCT_DATA_URL = "https://api.digiseller.ru/api/products/{product_id}/data"
XBOX_PLATFORM_ATTRIBUTE = "37799-80935"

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
_DIGIT_TO_ROMAN = {digit: roman for roman, digit in _ROMAN_TO_DIGIT.items()}

_TWO_DP = Decimal("0.01")
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WORD_RE = re.compile(r"[a-z0-9]+", re.IGNORECASE)

_STOPWORDS = frozenset({"the", "a", "an", "of", "and", "or", "for", "in", "on", "to", "with"})
_COLLECTION_OR_BUNDLE_RE = re.compile(
    r"\b(?:collection|complete|bundle|trilogy|anthology)\b",
    re.IGNORECASE,
)
_COLLECTION_KEYWORD_SET = frozenset({"collection", "complete", "bundle", "trilogy", "anthology"})
_BENIGN_COLLECTION_BETWEEN_TOKENS = frozenset(
    {
        "xbox",
        "series",
        "one",
        "x",
        "s",
        "xs",
        "key",
        "keys",
        "code",
        "codes",
        "digital",
        "edition",
        "global",
        "us",
        "usa",
        "eu",
        "ru",
        "remastered",
        "enhanced",
        "definitive",
        "standard",
        "standart",
        "ultimate",
        "deluxe",
        "gold",
        "complete",
    }
)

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

# Explicit platform negations stripped before checking competing storefronts
_NEGATED_PLATFORM_RE = re.compile(
    r"(?:"
    r"\b(?:not|no|without|non)[\s\-]+(?:steam|ps[345]|playstation|psn|nintendo|switch|"
    r"epic(?:\s*games?)?|egs|rockstar|social\s*club|uplay|ubisoft\s*connect|gog|battle\.?net|origin|ea\s*app)\b|"
    r"(?:не|без|кроме)\s+(?:steam|стим\w*|ps[345]|playstation|psn|nintendo|switch|"
    r"epic(?:\s*games?)?|egs|rockstar|social\s*club|uplay|ubisoft|gog|battle\.?net|origin|ea\s*app)"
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

# DLC / Cosmetic Packs / Named Expansions / Currency / Subscriptions
_DLC_OR_SUB_RE = re.compile(
    r"(?:\bdlc\b|\badd-?ons?\b|\bexpansion(?:\s+pass)?\b|\bseason\s*pass\b|дополнени\w*|\bаддон\w*\b|сезонн\w*\s+пропуск|"
    r"\bblood\s+(?:and|&)\s+wine\b|кровь\s+и\s+вино|\bhearts\s+of\s+stone\b|каменные\s+сердца|"
    r"\b(?:cosmetic|skin|weapon|hunter|reaver|character|gear|starter|outfit)\s+set\b|\bcosmetic\w*\b|"
    r"\bpacks?\b|\bupgrade(?:\s+to)?\b|апгрейд|\bgame\s*pass\b|\bea\s*play\b|\bsubscription\b|подписк\w*|"
    r"\bpoints\b|\bcoins\b|\btokens?\b|\bтокен\w*\b|\bcurrenc(?:y|ies)\b|валют\w*|\bcredits\b|\bgems?\b|"
    r"\bv-?bucks\b|в-?бакс\w*|\bshark\s*(?:cash\s*)?card\b|"
    r"\btrial\b|\bsoundtrack\b|\bartbook\b|саундтрек)",
    re.IGNORECASE,
)

# Focused product-type / requirement patterns safe to scan across listing descriptions
# without triggering on promotional base-game synopses ("includes free DLCs/expansions")
_DESC_DLC_OR_ADDON_RE = re.compile(
    r"(?:"
    r"\bproduct\s+type\s*[-:]\s*(?:digital\s+)?(?:add-?on|dlc|expansion|season\s*pass|upgrade|currency|subscription)\b|"
    r"\btype\s*:\s*(?:digital\s+)?(?:add-?on|dlc|expansion|season\s*pass|upgrade|in-?game\s+(?:item|currency|content))\b|"
    r"тип\s+(?:товара|продукта)\s*[-:]\s*(?:дополнени\w*|dlc|подписк\w*|валют\w*)|"
    r"\brequires?\s+(?:the\s+)?(?:base|original|full)\s+game\b|"
    r"(?:требуется|необходима)\s+(?:базовая|оригинальная)\s+игра|"
    r"\bthis\s+is\s+(?:a|an)\s+(?:dlc|add-?on|expansion)\b|"
    r"(?:это|является)\s+дополнени\w*"
    r")",
    re.IGNORECASE,
)

# Currency/subscription-only description guard used when the target game itself is a
# Collection/Complete/Bundle/Trilogy/Anthology (which legitimately mentions expansions/add-ons).
_DESC_CURRENCY_OR_SUB_RE = re.compile(
    r"(?:"
    r"\bproduct\s+type\s*[-:]\s*(?:digital\s+)?(?:currency|subscription)\b|"
    r"\btype\s*:\s*(?:digital\s+)?(?:in-?game\s+currency|currency|subscription)\b|"
    r"тип\s+(?:товара|продукта)\s*[-:]\s*(?:подписк\w*|валют\w*)"
    r")",
    re.IGNORECASE,
)

# Strictly rejected in title (unconditional)
# NOTE: Region/VPN words (Argentina, Turkey, Nigeria, Egypt, Brazil, India, VPN, etc.)
# are intentionally NOT rejected: on Plati.market all Xbox keys compete in cheapest-first order.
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

# Benign "Xbox Home Console feature is available" note allowed when key delivery is confirmed
_BENIGN_HOME_FEATURE_RE = re.compile(
    r"\b(?:xbox\s+)?home\s+console\s+(?:feature|function|mode|option|support)\b"
    r"(?:\s+is\s+(?:available|supported))?",
    re.IGNORECASE,
)

# Account-credential / purchase-service / account-sharing / rental / home-sharing traps.
# Replaces bare \bshared\b with account-specific phrasing so synopses like
# "the shared living world of Red Dead Online" pass cleanly.
_STRICT_DESC_REJECT_RE = re.compile(
    r"(?:"
    r"данные\s+от\s+(?:вашего\s+|своего\s+)?аккаунт\w*|"
    r"логин\s+и\s+пароль|"
    r"вход\s+(?:в|на)\s+(?:ваш\s+|свой\s+)?аккаунт\w*|"
    r"покупка\s+(?:игры\s+)?на\s+(?:ваш\s+|свой\s+|любой\s+)?аккаунт\w*|"
    r"покупка\s+на\s+(?:ваш|свой)\s+(?:профиль|xbox)|"
    r"активац\w*\s+на\s+(?:наш|новый|любой)\s+аккаунт\w*|"
    r"с\s+заходом|"
    r"(?:выдача|передача|предоставление)\s+(?:данных\s+от\s+)?аккаунта|"
    r"общий\s+аккаунт|домашний\s+аккаунт|"
    r"\bобщ(?:ий|ая|ее|ие|его|ему|им|ем|ей|ую|их|ими)\s+(?:аккаунт\w*|профил\w*|доступ\w*|логин\w*)\b|"
    r"\b(?:provide|send|give|share)\s+(?:us\s+)?(?:your\s+)?(?:account\s+)?(?:login|credentials|password)\b|"
    r"\blogin\s+and\s+password(?:\s+required)?\b|"
    r"\b(?:shared\s+(?:account|profile|login|access|library|xbox|console|game\s+pass|offline)|"
    r"account\s+(?:login|sharing))\b|"
    r"\b(?:buy|purchase|acquire)\s+(?:on|to)\s+your\s+(?:microsoft\s+)?account\b|"
    r"\bproduct\s+type\s*[:\-]\s*(?:purchase\s+)?service\b|"
    r"\bactivation\s+on\s+(?:my|our)\s+(?:microsoft\s+)?account\b|"
    r"\b(?:for|to)\s+(?:absolutely\s+)?any\s+account\b|"
    r"\bwe(?:'ll|\s+will)\s+buy\s+(?:for|on|to)\s+(?:absolutely\s+)?any\s+account\b|"
    r"аренда|\brent(?:al)?\b|\boffline\b|офф?лайн|"
    r"\bp[123]\b|\bп[123]\b|"
    r"\bhome\s+(?:console|xbox|account|activation|share|sharing)\b|\bmake\s+home\b|\bset\s+(?:as\s+)?home\b|"
    r"домашн\w*\s+консол\w*|сделать\s+домашней"
    r")",
    re.IGNORECASE,
)

# Options field credential / account-activation inspection patterns
_OPTION_CREDENTIAL_LABEL_RE = re.compile(
    r"(?:\bemail\b|\be-?mail\b|\bpass(?:word)?\b|\blogin\b|логин|парол\w*|почт\w*|"
    r"\b(?:xbox|microsoft)\s*(?:profile|account|login)\b|профил\w*|аккаунт\w*|учетн\w*)",
    re.IGNORECASE,
)
_OPTION_ACCOUNT_ACTIVATION_RE = re.compile(
    r"(?:\b(?:new|any)\s+account\b|\bactivation\s+on\s+(?:my|our)\s+(?:microsoft\s+)?account\b|"
    r"\bfor\s+(?:new|any)\s+account\b|\bto\s+any\s+account\b|\brent(?:al)?\b|аренда|"
    r"общий\s+аккаунт|новый\s+аккаунт|любой\s+аккаунт|с\s+заходом|\bshared\s+account\b)",
    re.IGNORECASE,
)

_BARE_HOME_RE = re.compile(r"\bhome\b", re.IGNORECASE)

_SEARCH_PUNCT_RE = re.compile(r"(?<!\d),(?!\d)|[;!?()[\]{}\"]+")
_PAREN_XBOX_RE = re.compile(r"[\(\[]\s*xbox[^\]\)]*[\)\]]", re.IGNORECASE)
_SUBTITLE_NOISE_RE = re.compile(
    r"(?:"
    r"\bremastered\b|\bremaster\b|ремастер\w*|"
    r"\benhanced\b|\bnext[\s\-]*gen\b|\bcross[\s\-]*gen(?:\s+(?:bundle|edition|version))?\b|"
    r"\bdigital\s+version\b|"
    r"\bfor\s+xbox(?:\s+one|\s+series\s*[xs])?\b|"
    r"\bxbox\s+series\s+x\s*[/|&]?\s*s\b|\bxbox\s+series\s+[xs]\b|\bxbox\s+one\b|"
    r"\bseries\s+x\s*[/|&]?\s*s\b|\bseries\s+xs\b"
    r")",
    re.IGNORECASE,
)
_PROMO_NUMBER_RE = re.compile(r"\b24\s*/\s*7\b|\b100\s*%", re.IGNORECASE)

# Facet parsing & classification helpers
_FACET_INPUT_RE = re.compile(
    r"<input\b[^>]*class=[\"'][^\"']*id_c_radios[^\"']*[\"'][^>]*>",
    re.IGNORECASE,
)
_FACET_VALUE_RE = re.compile(r'value=["\'](\d+)["\']', re.IGNORECASE)
_FACET_NAME_RE = re.compile(r'data-name=["\']([^"\']*)["\']', re.IGNORECASE)
_SUGGEST_ID_RE = re.compile(r"/(\d+)/?$")

_FACET_BAD_RE = re.compile(
    r"(?:\baccounts?\b|\bservices?\b|\bactivation\b|\bdlc\b|\bseason\s*pass\b|\bupgrade\b|"
    r"\bcurrency\b|\bin-?game\b|\brent(?:al)?\b|аккаунт\w*|услуг\w*|аренд\w*|дополнени\w*|апгрейд\w*)",
    re.IGNORECASE,
)
_FACET_KEY_RE = re.compile(r"(?:\bcodes?\b|\bkeys?\b|код\w*|ключ\w*)", re.IGNORECASE)
_FACET_BUNDLE_RE = re.compile(r"\bbundle\b|бандл", re.IGNORECASE)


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
    """Strip edition markers, platform/remaster subtitle noise, and dangling suffixes."""
    cleaned = _PAREN_XBOX_RE.sub(" ", title)
    cleaned = _clean_search_query(cleaned)
    cleaned = strip_edition_markers(cleaned)
    cleaned = _SUBTITLE_NOISE_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = re.sub(
        r"(?:\s+(?:the|and|with|for))*[\s&:\-–—|/,.]*$",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    return re.sub(r"\s+", " ", cleaned).strip()


def _build_search_query(game_title: str) -> str:
    """
    Extract a clean base game search query for Plati suggest / Cataloguer lookup.

    Strips colons/dashes, edition markers, dangling ``"The"``/``"&"``, and
    subtitle/remaster/platform noise without appending ``"xbox"``.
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
    """Extract USD price from Digiseller /data, /list2, or search/cataloguer payloads."""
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

    base_currency = str(product.get("base_currency") or "").upper()
    if base_currency == "USD" and product.get("base_price") not in (None, ""):
        return _to_decimal_2dp(product.get("base_price"))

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


def _extract_unexpected_digits(xbox_title: str, listing_title: str) -> set[str]:
    """Return digits present in ``listing_title`` that diverge from ``xbox_title`` sequel numbers."""
    game_tokens = _core_title_tokens(xbox_title)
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
    listing_base_no_ed = re.sub(
        r"\b(?:xbox|series|key|code|us|usa|global|region|free|digital|edition)\b",
        " ",
        listing_base_no_ed,
        flags=re.IGNORECASE,
    )
    listing_digits = {t for t in _WORD_RE.findall(listing_base_no_ed) if t.isdigit()}
    return listing_digits - game_digits - {"25"}


def _collection_title_has_foreign_qualifier(
    xbox_title: str,
    listing_title: str,
    game_tokens: Sequence[str],
) -> bool:
    """
    When ``xbox_title`` names a Collection/Bundle/Trilogy/Anthology (e.g.
    ``"Destiny 2: The Collection"``), reject competing distinct collections like
    ``"Destiny 2: Armory Collection"`` or ``"Destiny 2: Legacy Collection"`` or
    reverse-ordered mashups like ``"Dishonored The Complete Collection +Destiny 2"``.
    """
    norm_xbox = normalize_title_punctuation(xbox_title)
    if not _COLLECTION_OR_BUNDLE_RE.search(norm_xbox) or not game_tokens:
        return False

    xbox_words = _WORD_RE.findall(_clean_search_query(_normalize_match_numbers(xbox_title)).lower())
    target_coll_words = {w for w in xbox_words if w in _COLLECTION_KEYWORD_SET}
    if not target_coll_words:
        return False

    listing_words = _WORD_RE.findall(
        _clean_search_query(_normalize_match_numbers(listing_title)).lower()
    )
    first_tok = game_tokens[0]
    first_aliases = {first_tok}
    if first_tok in _ROMAN_TO_DIGIT:
        first_aliases.add(_ROMAN_TO_DIGIT[first_tok])
    elif first_tok in _DIGIT_TO_ROMAN:
        first_aliases.add(_DIGIT_TO_ROMAN[first_tok])

    start_idx: Optional[int] = None
    for idx, tok in enumerate(listing_words):
        if tok in first_aliases:
            start_idx = idx
            break
    if start_idx is None:
        return True

    coll_idx: Optional[int] = None
    for idx in range(start_idx, len(listing_words)):
        if listing_words[idx] in target_coll_words:
            coll_idx = idx
            break
    if coll_idx is None:
        return True

    allowed = set(game_tokens) | _STOPWORDS | _BENIGN_COLLECTION_BETWEEN_TOKENS
    for tok in game_tokens:
        if tok in _ROMAN_TO_DIGIT:
            allowed.add(_ROMAN_TO_DIGIT[tok])
        elif tok in _DIGIT_TO_ROMAN:
            allowed.add(_DIGIT_TO_ROMAN[tok])

    for tok in listing_words[start_idx + 1 : coll_idx]:
        if tok.isdigit() or tok in allowed:
            continue
        return True
    return False


def _titles_match_game(xbox_title: str, listing_title: str) -> bool:
    """Verify listing_title corresponds to xbox_title (and isn't a different sequel or DLC)."""
    game_tokens = _core_title_tokens(xbox_title)
    if not game_tokens:
        return False

    listing_clean = _clean_search_query(_normalize_match_numbers(listing_title)).lower()
    listing_tokens = set(_WORD_RE.findall(listing_clean))
    listing_tokens_expanded = set(listing_tokens)
    for tok in listing_tokens:
        if tok in _ROMAN_TO_DIGIT:
            listing_tokens_expanded.add(_ROMAN_TO_DIGIT[tok])
        elif tok in _DIGIT_TO_ROMAN:
            listing_tokens_expanded.add(_DIGIT_TO_ROMAN[tok])

    if not all(tok in listing_tokens_expanded for tok in game_tokens):
        return False

    if _extract_unexpected_digits(xbox_title, listing_title):
        return False

    if _collection_title_has_foreign_qualifier(xbox_title, listing_title, game_tokens):
        return False

    norm_listing = normalize_title_punctuation(listing_title)
    norm_xbox = normalize_title_punctuation(xbox_title)
    if _DLC_OR_SUB_RE.search(norm_listing) and not _DLC_OR_SUB_RE.search(norm_xbox):
        return False

    return True


def _serialize_and_check_options(
    raw_options: Any,
    *,
    target_edition: Optional[str] = None,
    match_edition: bool = False,
) -> tuple[str, Optional[str]]:
    """
    Serialize Digiseller ``product["options"]`` into readable text and detect
    account-credential inputs, account-activation defaults, or multi-edition mismatch.
    """
    if not isinstance(raw_options, list) or not raw_options:
        return "", None

    parts: list[str] = []
    target_canon = extract_edition(target_edition or "Standard")

    for opt in raw_options:
        if not isinstance(opt, dict):
            continue
        opt_type = str(opt.get("type") or "").strip().lower()
        label = _strip_html(str(opt.get("label") or ""))
        comment = _strip_html(str(opt.get("comment") or ""))
        required = opt.get("required") in (1, "1", True)
        header_text = f"{label} {comment}".strip()
        if header_text:
            parts.append(header_text)

        if opt_type in ("text", "textarea"):
            if _OPTION_CREDENTIAL_LABEL_RE.search(header_text):
                return " | ".join(parts), "rejected_options_credentials"
            if required and _OPTION_ACCOUNT_ACTIVATION_RE.search(header_text):
                return " | ".join(parts), "rejected_options_account"

        variants = opt.get("variants") if isinstance(opt.get("variants"), list) else []
        variant_texts: list[str] = []
        edition_variants: list[tuple[bool, set[str]]] = []

        for var in variants:
            if not isinstance(var, dict):
                continue
            v_text = _strip_html(str(var.get("text") or ""))
            if not v_text:
                continue
            variant_texts.append(v_text)
            is_default = var.get("default") in (1, "1", True)
            if opt_type in ("radio", "select") or required:
                if (is_default or not any(isinstance(v, dict) and v.get("default") in (1, "1", True) for v in variants)) and _OPTION_ACCOUNT_ACTIVATION_RE.search(v_text):
                    parts.extend(variant_texts)
                    return " | ".join(parts), "rejected_options_account"
            if is_default and _OPTION_ACCOUNT_ACTIVATION_RE.search(v_text):
                parts.extend(variant_texts)
                return " | ".join(parts), "rejected_options_account"

            ed_set = extract_all_editions(v_text)
            if ed_set:
                edition_variants.append((is_default, ed_set))

        if variant_texts:
            parts.append(" / ".join(variant_texts))

        if (
            match_edition
            and opt_type in ("radio", "select")
            and len(edition_variants) >= 2
        ):
            distinct_eds = set().union(*(eds for _, eds in edition_variants))
            if len(distinct_eds) >= 2:
                default_eds = [eds for is_def, eds in edition_variants if is_def]
                if not default_eds or target_canon not in default_eds[0]:
                    return " | ".join(parts), "edition_mismatch"

    return " | ".join(parts), None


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
    allow_xbox_from_provenance: bool = False,
) -> tuple[bool, Optional[str]]:
    """
    Shared checks on seller ID, platform, title blacklist, game match, and edition.
    When ``allow_xbox_from_provenance=True`` (listing sourced from a verified Plati
    Xbox Code facet or hydrated description confirming Xbox), skips demanding ``xbox``
    inside ``listing_title`` itself (e.g., ``FreshKeys`` ``5646372`` ``"ARC Raiders"``).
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

    # Strip negated competing storefronts such as "(не steam)" / "(not steam)" BEFORE
    # testing _OTHER_PLATFORM_TITLE_RE so legitimate keys like ossis #4748139 pass.
    title_for_platform = _NEGATED_PLATFORM_RE.sub(" ", title_minus_game)
    if _OTHER_PLATFORM_TITLE_RE.search(title_for_platform):
        reason = "competing_platform_in_title" if _XBOX_PLATFORM_RE.search(title_norm) else "non_xbox_platform"
        return False, reason

    if _STRICT_TITLE_REJECT_RE.search(title_norm):
        return False, "rejected_title_keyword"

    if _BARE_HOME_RE.search(title_minus_game):
        return False, "rejected_home_keyword"

    if not allow_xbox_from_provenance and not _XBOX_PLATFORM_RE.search(title_norm):
        return False, "missing_xbox_platform_signal"

    if not _titles_match_game(xbox_title, title_norm):
        return False, "title_or_dlc_mismatch"

    if match_edition:
        target_edition = xbox_edition or extract_edition(xbox_title)
        allow_bundle = bool(_COLLECTION_OR_BUNDLE_RE.search(normalize_title_punctuation(xbox_title)))
        if not editions_match(target_edition, title_norm, allow_bundle=allow_bundle):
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
    options: Any = None,
    options_text: str = "",
    from_xbox_code_facet: bool = False,
) -> tuple[bool, Optional[str]]:
    """
    Apply strict filtering rules to decide if a Plati/Digiseller listing is a
    genuine 25-digit Xbox digital key (any region/VPN) matching the target game & edition.
    """
    desc_norm = _strip_html(listing_description)
    desc_confirms_xbox = bool(desc_norm and _XBOX_PLATFORM_RE.search(desc_norm))
    allow_provenance_xbox = bool(from_xbox_code_facet or desc_confirms_xbox)

    ok, reason = _check_title_identity_and_blacklist(
        xbox_title=xbox_title,
        xbox_edition=xbox_edition,
        listing_title=listing_title,
        seller_id=seller_id,
        match_edition=match_edition,
        allow_xbox_from_provenance=allow_provenance_xbox,
    )
    if not ok:
        return False, reason

    title_norm = listing_title.strip()
    target_edition = xbox_edition or extract_edition(xbox_title)

    # Check structured product["options"] for credential fields, account defaults, or multi-edition traps
    opt_text_resolved = options_text
    if options is not None:
        ser_opt_text, opt_err = _serialize_and_check_options(
            options,
            target_edition=target_edition,
            match_edition=match_edition,
        )
        if opt_err is not None:
            return False, opt_err
        if not opt_text_resolved:
            opt_text_resolved = ser_opt_text
    elif options_text and _OPTION_CREDENTIAL_LABEL_RE.search(options_text) and re.search(
        r"\b(?:email|pass(?:word)?|login)\b|логин|парол\w*", options_text, re.IGNORECASE
    ):
        return False, "rejected_options_credentials"

    combined_text = f"{title_norm} {desc_norm} {opt_text_resolved}".strip()

    if desc_norm:
        desc_sanitized = _SAFE_DESC_NEGATIONS_RE.sub(" ", desc_norm)
        # Allow benign "Xbox Home Console feature is available" boilerplate when key signals exist
        if _DIGITAL_KEY_SIGNAL_RE.search(f"{title_norm} {desc_norm}"):
            desc_sanitized = _BENIGN_HOME_FEATURE_RE.sub(" ", desc_sanitized)
        if _STRICT_DESC_REJECT_RE.search(desc_sanitized):
            return False, "rejected_description_keyword"

        norm_xbox = normalize_title_punctuation(xbox_title)
        target_is_collection_or_bundle = bool(_COLLECTION_OR_BUNDLE_RE.search(norm_xbox))
        if target_is_collection_or_bundle:
            if _DESC_CURRENCY_OR_SUB_RE.search(desc_norm):
                return False, "title_or_dlc_mismatch"
        elif not _DLC_OR_SUB_RE.search(norm_xbox) and _DESC_DLC_OR_ADDON_RE.search(desc_norm):
            return False, "title_or_dlc_mismatch"

        if match_edition and detect_description_edition_conflict(
            target_edition, title_norm, desc_norm
        ):
            return False, "edition_mismatch"

    if opt_text_resolved and _OPTION_ACCOUNT_ACTIVATION_RE.search(opt_text_resolved):
        return False, "rejected_options_account"

    if not (_DIGITAL_KEY_SIGNAL_RE.search(f"{title_norm} {desc_norm}") or from_xbox_code_facet):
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


def _parse_game_facets_html(html_text: str) -> list[tuple[int, str]]:
    """Extract ``(id_c, label)`` pairs from Plati's ``#cat_selector`` radio inputs."""
    if not html_text:
        return []
    facets: list[tuple[int, str]] = []
    seen: set[int] = set()
    for tag in _FACET_INPUT_RE.findall(html_text):
        val_m = _FACET_VALUE_RE.search(tag)
        name_m = _FACET_NAME_RE.search(tag)
        if not val_m:
            continue
        id_c = _to_int(val_m.group(1), default=0)
        label = html.unescape(name_m.group(1)).strip() if name_m else ""
        if id_c > 0 and id_c not in seen:
            seen.add(id_c)
            facets.append((id_c, label))
    return facets


def _select_matching_xbox_facets(
    facets: Sequence[tuple[int, str]],
    *,
    target_edition: str,
    match_edition: bool = True,
) -> list[int]:
    """
    Pick valid Xbox Code/Key ``id_c`` facets matching ``target_edition`` while
    structurally excluding Accounts, Services, DLC, Season Pass, and Currency buckets.
    """
    target_norm = extract_edition(target_edition or "Standard").lower()
    generic_xbox_ids: list[int] = []
    exact_edition_ids: list[int] = []
    all_valid_ids: list[int] = []

    for id_c, label in facets:
        if id_c <= 0 or not label:
            continue
        if not _XBOX_PLATFORM_RE.search(label):
            continue
        if _FACET_BAD_RE.search(label):
            continue
        if not _FACET_KEY_RE.search(label):
            continue
        if target_norm != "bundle" and _FACET_BUNDLE_RE.search(label):
            continue

        all_valid_ids.append(id_c)
        found_eds = extract_all_editions(label)
        non_std_eds = found_eds - {"Standard"}

        if not match_edition:
            continue

        if target_norm == "standard":
            if not non_std_eds:
                exact_edition_ids.append(id_c)
        else:
            if target_norm in {e.lower() for e in non_std_eds}:
                exact_edition_ids.append(id_c)
            elif not non_std_eds:
                generic_xbox_ids.append(id_c)

    if not match_edition:
        return all_valid_ids
    if exact_edition_ids:
        return exact_edition_ids
    if target_norm != "standard":
        return generic_xbox_ids
    return []


def _parse_block_goods_html(
    raw_text: str,
    *,
    id_cb: int,
    id_c: int,
) -> list[dict[str, Any]]:
    """
    Parse Plati ``/asp/block_goods_category_2.asp`` pipe-delimited
    ``total|min|max|<html>`` payload into candidate dicts flagged with
    ``from_xbox_code_facet=True``.
    """
    if not raw_text:
        return []
    parts = raw_text.split("|", 3)
    html_part = parts[3] if len(parts) == 4 else raw_text
    cards = html_part.split('<li class="section-list__item')
    candidates: list[dict[str, Any]] = []
    for card in cards[1:]:
        m_pid = re.search(r'product_id=["\'](\d+)["\']', card, re.IGNORECASE)
        if not m_pid:
            continue
        pid = _to_int(m_pid.group(1), default=0)
        if pid <= 0:
            continue
        m_title = re.search(r'class=["\']card[^"\']*["\'][^>]*title=["\']([^"\']*)["\']', card, re.IGNORECASE)
        if not m_title:
            m_title = re.search(r'title=["\']([^"\']*)["\'][^>]*product_id=["\']\d+["\']', card, re.IGNORECASE)
        title = html.unescape(m_title.group(1)).strip() if m_title else ""
        m_price = re.search(
            r'class=["\']title-bold[^"\']*["\'][^>]*>\s*([0-9]+(?:[.,][0-9]+)?)',
            card,
            re.IGNORECASE,
        )
        price_usd = _to_decimal_2dp(m_price.group(1)) if m_price else None
        candidates.append(
            {
                "id": pid,
                "name": title,
                "price_usd": str(price_usd) if price_usd is not None else "",
                "is_available": 1,
                "from_xbox_code_facet": True,
                "facet_id_cb": id_cb,
                "facet_id_c": id_c,
            }
        )
    return candidates


def _parse_cataloguer_items(payload: Any) -> list[dict[str, Any]]:
    """Normalize ``api.digiseller.com/api/cataloguer/front/products`` JSON items."""
    if not isinstance(payload, dict):
        return []
    content = payload.get("content")
    if not isinstance(content, dict):
        return []
    items = content.get("items") or content.get("products") or []
    if not isinstance(items, list):
        return []

    out: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        pid = _to_int(item.get("product_id") or item.get("id"), default=0)
        if pid <= 0:
            continue

        raw_names = item.get("name")
        name_en = ""
        name_ru = ""
        if isinstance(raw_names, list):
            for entry in raw_names:
                if not isinstance(entry, dict):
                    continue
                loc = str(entry.get("locale") or "").lower()
                val = html.unescape(str(entry.get("value") or "")).strip()
                if not val:
                    continue
                if loc.startswith("en") and not name_en:
                    name_en = val
                elif loc.startswith("ru") and not name_ru:
                    name_ru = val
                elif not name_en:
                    name_en = val
        elif isinstance(raw_names, str):
            name_en = html.unescape(raw_names).strip()

        price_val = item.get("price")
        currency = str(item.get("currency") or "USD").upper()
        sales_hidden = bool(item.get("hide_total_sales"))
        total_sales = -1 if sales_hidden else _to_int(item.get("total_sales"), default=0)

        out.append(
            {
                "id": pid,
                "name_eng": name_en or name_ru,
                "name": name_ru or name_en,
                "price": price_val,
                "currency": currency,
                "price_usd": price_val if currency == "USD" else None,
                "id_seller": item.get("seller_id"),
                "seller_name": str(item.get("seller_name") or "").strip(),
                "cnt_sell": total_sales,
                "is_available": 1,
                "from_xbox_code_facet": False,
            }
        )
    return out


def parse_product_data_payload(
    data: dict[str, Any],
    *,
    target_edition: Optional[str] = None,
    match_edition: bool = False,
) -> Optional[dict[str, Any]]:
    """
    Normalize ``GET /api/products/{id}/data`` (or ``list2`` item dict) into a clean
    candidate dict, preserving ``options`` & ``options_text`` and hidden-sales ``-1``.
    """
    if not isinstance(data, dict):
        return None
    if data.get("retval") not in (None, 0, "0"):
        return None

    prod = data.get("product") if isinstance(data.get("product"), dict) else data
    product_id = _to_int(prod.get("id"), default=0)
    if product_id <= 0:
        return None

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
    sales_hidden = (
        stats.get("sales_hidden") in (1, "1", True)
        or prod.get("cnt_sell_hidden") in (1, "1", True)
    )
    raw_sales = (
        stats.get("sales")
        if stats.get("sales") is not None
        else (
            stats.get("sells")
            if stats.get("sells") is not None
            else (prod.get("sales_count") if prod.get("sales_count") is not None else prod.get("cnt_sell"))
        )
    )
    sales_count = -1 if sales_hidden else _to_int(raw_sales, default=0)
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

    raw_options = prod.get("options")
    options_text, _ = _serialize_and_check_options(
        raw_options,
        target_edition=target_edition,
        match_edition=match_edition,
    )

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
        "options": raw_options,
        "options_text": options_text,
    }


def _prefilter_search_item(
    item: dict[str, Any],
    *,
    xbox_title: str,
    target_edition: Optional[str],
    match_edition: bool,
    from_xbox_code_facet: bool = False,
) -> tuple[bool, Optional[str]]:
    """
    Pre-filter one candidate item using all available title variants before
    issuing ``list2`` or ``/data`` requests.
    """
    cand_seller_id = _to_int(item.get("id_seller") or item.get("seller_id"), default=0) or None
    if (
        settings.DIGISELLER_SELLER_ID > 0
        and cand_seller_id is not None
        and cand_seller_id == settings.DIGISELLER_SELLER_ID
    ):
        return False, "own_seller_listing"

    raw_titles: list[str] = []
    if isinstance(item.get("_alt_titles"), list):
        for val in item["_alt_titles"]:
            sval = html.unescape(str(val or "")).strip()
            if sval and sval not in raw_titles:
                raw_titles.append(sval)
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
            allow_xbox_from_provenance=from_xbox_code_facet,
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
        if _extract_unexpected_digits(xbox_title, cand_title):
            return False, "title_or_dlc_mismatch"

        ok, reason = _check_title_identity_and_blacklist(
            xbox_title=xbox_title,
            xbox_edition=target_edition,
            listing_title=cand_title,
            seller_id=cand_seller_id,
            match_edition=match_edition,
            allow_xbox_from_provenance=from_xbox_code_facet,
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


def _suggest_tokens(title: str, *, expand_gta: bool = False) -> list[str]:
    norm = _strip_subtitle_and_edition_noise(_normalize_match_numbers(title)).lower()
    out: list[str] = []
    for tok in _WORD_RE.findall(norm):
        if tok in _STOPWORDS:
            continue
        if expand_gta and tok == "gta":
            out.extend(["grand", "theft", "auto"])
            continue
        out.append(_ROMAN_TO_DIGIT.get(tok, tok))
    return out


def _score_suggest_payload(
    payload: Any,
    target_toks: Sequence[str],
    *,
    allow_subset: bool = False,
    expand_gta: bool = False,
) -> Optional[int]:
    """Select the highest-scoring canonical Plati ``Games`` ``ID_CB`` from a suggest JSON list."""
    if not isinstance(payload, list) or not target_toks:
        return None
    target_set = set(target_toks)
    target_digits = {t for t in target_toks if t.isdigit()}

    best: Optional[tuple[int, float, int, int]] = None
    for item in payload:
        if not isinstance(item, dict):
            continue
        if str(item.get("type") or "").strip().lower() != "games":
            continue
        link = str(item.get("link") or "").strip()
        m_id = _SUGGEST_ID_RE.search(link)
        if not m_id:
            continue
        id_cb = _to_int(m_id.group(1), default=0)
        if id_cb <= 0:
            continue

        name = html.unescape(str(item.get("name") or "")).strip()
        cand_toks = _suggest_tokens(name, expand_gta=expand_gta)
        if not cand_toks:
            continue
        cand_digits = {t for t in cand_toks if t.isdigit()}
        if cand_digits != target_digits:
            continue

        cand_set = set(cand_toks)
        overlap = len(target_set & cand_set)
        if overlap == 0:
            continue
        recall = overlap / len(target_set)
        precision = overlap / len(cand_set)
        if allow_subset:
            if precision < 1.0:
                continue
        elif recall < 0.75 or precision < 0.75:
            continue
        f1 = (2.0 * overlap) / (len(target_set) + len(cand_set))
        exact = 1 if target_set == cand_set else 0
        score = (exact, round(f1, 6), -len(cand_toks), -id_cb)
        if best is None or score > best:
            best = score

    return -best[3] if best is not None else None


def _build_suggest_fallback_queries(query_base: str, original_title: str) -> list[tuple[str, bool, bool]]:
    """
    Build ``(query, allow_subset, expand_gta)`` fallback queries for ``/api/suggest.ashx``
    when the primary query returns no canonical ``Games`` entry:
      - Roman <-> Arabic & ``Grand Theft Auto`` <-> ``GTA`` aliases (e.g. ``GTA 6``, ``Grand Theft Auto 6``)
      - Base-franchise strip for Collection/Bundle/Trilogy/Anthology titles (e.g. ``Destiny 2``)
    """
    fallbacks: list[tuple[str, bool, bool]] = []
    seen_q: set[str] = {query_base.strip().lower()}

    def _add(q_str: str, *, allow_subset: bool = False, expand_gta: bool = False) -> None:
        cleaned = re.sub(r"\s+", " ", q_str).strip()
        low = cleaned.lower()
        if cleaned and low not in seen_q:
            seen_q.add(low)
            fallbacks.append((cleaned, allow_subset, expand_gta))

    q_low = query_base.lower()
    # Roman <-> Arabic swap (e.g. "Grand Theft Auto VI" -> "Grand Theft Auto 6")
    swapped_roman = re.sub(
        r"\b(ii|iii|iv|v|vi|vii|viii|ix|x)\b",
        lambda m: _ROMAN_TO_DIGIT[m.group(1).lower()],
        query_base,
        flags=re.IGNORECASE,
    )
    if swapped_roman.lower() != q_low:
        _add(swapped_roman, expand_gta=True)

    # Explicit GTA 6 / Grand Theft Auto 6 / GTA 5 / Grand Theft Auto 5 aliases
    if re.search(r"\b(?:grand\s+theft\s+auto|gta)\b", q_low):
        if re.search(r"\b(?:6|vi)\b", q_low):
            for alias in ("Grand Theft Auto 6", "GTA 6", "Grand Theft Auto VI"):
                _add(alias, expand_gta=True)
        elif re.search(r"\b(?:5|v)\b", q_low):
            for alias in ("Grand Theft Auto 5", "GTA 5", "Grand Theft Auto V"):
                _add(alias, expand_gta=True)

    if _COLLECTION_OR_BUNDLE_RE.search(original_title) or _COLLECTION_OR_BUNDLE_RE.search(query_base):
        base_stripped = re.sub(
            r"(?:\s+\bthe\b)?\s+\b(?:collection|complete|bundle|trilogy|anthology)\b.*$",
            "",
            query_base,
            flags=re.IGNORECASE,
        ).strip()
        if base_stripped:
            _add(base_stripped, allow_subset=True, expand_gta=False)

    return fallbacks


class PlatiAnalyzer:
    """Async Plati.market / Digiseller public competitor scanner (Option C Hybrid)."""

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        search_rows: int = 80,
        max_detail_fetches: int = 12,
        early_exit_target: int = 5,
        prehydrate_limit: int = 24,
        top_n: int = 5,
        max_concurrency: int = 3,
        min_delay_s: float = 0.25,
        max_retries: int = 2,
        base_backoff_s: float = 0.5,
        timeout_s: float = 10.0,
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
        self._early_exit_target = max(1, early_exit_target)
        self._prehydrate_limit = max(1, prehydrate_limit)
        self._top_n = max(1, top_n)
        self._last_discovery_meta: dict[tuple[str, str], dict[str, Any]] = {}
        self.last_list2_failed: bool = False

    def get_last_discovery_meta(
        self,
        game_title: str,
        edition: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Return Option C discovery metadata from the latest scan of ``(game_title, edition)``."""
        target_edition = edition or extract_edition(game_title)
        return self._last_discovery_meta.get((game_title, target_edition))

    async def _fetch_suggest_payload(self, query: str) -> Any:
        try:
            response = await self._http.get(
                PLATI_SUGGEST_URL,
                params={"q": query, "lang": "en-US"},
                headers={"Accept": "application/json"},
            )
            return response.json()
        except (httpx.HTTPError, ValueError) as exc:
            logger.debug("Plati suggest failed for {!r}: {}", query, exc)
            return None

    async def _resolve_game_category(
        self,
        query_base: str,
        original_title: str,
    ) -> Optional[int]:
        """Resolve Plati canonical game ``ID_CB`` via ``plati.market/api/suggest.ashx``."""
        target_toks = _suggest_tokens(query_base) or _suggest_tokens(original_title)
        if not target_toks:
            return None

        payload = await self._fetch_suggest_payload(query_base)
        matched = _score_suggest_payload(payload, target_toks)
        if matched is not None:
            return matched

        for alt_query, allow_subset, expand_gta in _build_suggest_fallback_queries(
            query_base, original_title
        ):
            alt_payload = await self._fetch_suggest_payload(alt_query)
            alt_target = (
                _suggest_tokens(query_base, expand_gta=expand_gta)
                or _suggest_tokens(original_title, expand_gta=expand_gta)
            )
            matched = _score_suggest_payload(
                alt_payload,
                alt_target,
                allow_subset=allow_subset,
                expand_gta=expand_gta,
            )
            if matched is not None:
                return matched
        return None

    async def _fetch_game_facet_candidates(
        self,
        id_cb: int,
        *,
        target_edition: str,
        match_edition: bool,
    ) -> tuple[list[int], list[dict[str, Any]]]:
        """Fetch Plati ``/games/product/{id_cb}`` facets and ``block_goods_category_2.asp`` rows."""
        try:
            page_resp = await self._http.get(
                PLATI_GAME_PAGE_URL.format(id_cb=id_cb),
                params={"lang": "en-US"},
                headers={"Accept": "text/html"},
            )
        except httpx.HTTPError as exc:
            logger.debug("Plati game page fetch failed for id_cb={}: {}", id_cb, exc)
            return [], []

        facets = _parse_game_facets_html(page_resp.text)
        selected_ids = _select_matching_xbox_facets(
            facets,
            target_edition=target_edition,
            match_edition=match_edition,
        )
        if not selected_ids:
            return [], []

        rows_list = await asyncio.gather(
            *(
                self._fetch_block_goods_rows(id_cb=id_cb, id_c=id_c)
                for id_c in selected_ids
            )
        )
        merged: list[dict[str, Any]] = []
        for rows in rows_list:
            merged.extend(rows)
        return selected_ids, merged

    async def _fetch_block_goods_rows(
        self,
        *,
        id_cb: int,
        id_c: int,
        rows: int = 24,
    ) -> list[dict[str, Any]]:
        """Query Plati ``/asp/block_goods_category_2.asp`` sorted by USD price asc."""
        try:
            resp = await self._http.get(
                PLATI_GAME_BLOCK_URL,
                params={
                    "id_cb": id_cb,
                    "id_c": id_c,
                    "sort": "price",
                    "page": 1,
                    "rows": rows,
                    "curr": "USD",
                    "lang": "en",
                },
                headers={"Accept": "text/html,*/*"},
            )
            return _parse_block_goods_html(resp.text, id_cb=id_cb, id_c=id_c)
        except httpx.HTTPError as exc:
            logger.debug(
                "Plati block_goods fetch failed for id_cb={}, id_c={}: {}",
                id_cb,
                id_c,
                exc,
            )
            return []

    async def _fetch_cataloguer_candidates(
        self,
        query_base: str,
        *,
        count: Optional[int] = None,
        category_id: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """Query Digiseller Cataloguer ElasticSearch with Xbox attribute ``37799-80935``."""
        req_count = min(max(count if count is not None else self._search_rows, 50), 100)
        params: list[tuple[str, Any]] = [
            ("ownerId", "plati"),
            ("currency", "USD"),
            ("sortBy", "price-asc"),
            ("page", "1"),
            ("count", str(req_count)),
            ("productName", query_base),
            ("getProductsRecursive", "true"),
            ("attributes[]", XBOX_PLATFORM_ATTRIBUTE),
            ("lang", "en-US"),
        ]
        if category_id is not None:
            params.append(("categoryId", str(category_id)))

        try:
            resp = await self._http.get(
                PLATI_CATALOGUER_PRODUCTS_URL,
                params=params,
                headers={"Accept": "application/json"},
            )
            return _parse_cataloguer_items(resp.json())
        except (httpx.HTTPError, ValueError) as exc:
            logger.debug("Cataloguer fetch failed for {!r}: {}", query_base, exc)
            return []

    async def fetch_products_list2(
        self,
        product_ids: Sequence[int],
    ) -> dict[int, dict[str, Any]]:
        """
        Batch pre-hydrate product metadata & HTML descriptions via public unauthenticated
        ``POST https://api.digiseller.ru/api/products/list2``.
        """
        self.last_list2_failed = False
        unique_ids = list(dict.fromkeys(int(pid) for pid in product_ids if int(pid) > 0))
        if not unique_ids:
            return {}

        result: dict[int, dict[str, Any]] = {}
        for idx in range(0, len(unique_ids), 100):
            chunk = unique_ids[idx : idx + 100]
            try:
                resp = await self._http.post(
                    DIGISELLER_LIST2_URL,
                    json={
                        "ids": chunk,
                        "base_currency": "USD",
                        "currency": "USD",
                        "lang": "en-US",
                    },
                    headers={"Accept": "application/json"},
                )
                payload = resp.json()
            except (httpx.HTTPError, ValueError) as exc:
                logger.debug("Digiseller list2 batch failed ({} ids): {}", len(chunk), exc)
                self.last_list2_failed = True
                continue

            items: list[Any]
            if isinstance(payload, list):
                items = payload
            elif isinstance(payload, dict):
                if payload.get("retval") not in (None, 0, "0"):
                    logger.debug(
                        "Digiseller list2 returned error retval={}", payload.get("retval")
                    )
                    self.last_list2_failed = True
                    continue
                items = (
                    payload.get("products")
                    or payload.get("content")
                    or payload.get("items")
                    or []
                )
            else:
                items = []

            for item in items:
                if not isinstance(item, dict):
                    continue
                pid = _to_int(item.get("id") or item.get("product_id"), default=0)
                if pid > 0:
                    result[pid] = item
        return result

    async def _fetch_product_data(
        self,
        product_id: int,
        *,
        target_edition: Optional[str] = None,
        match_edition: bool = False,
    ) -> Optional[dict[str, Any]]:
        """Fetch detailed USD info via ``GET /api/products/{id}/data`` with ``retval=5`` retry."""
        url = DIGISELLER_PRODUCT_DATA_URL.format(product_id=product_id)
        for attempt in range(2):
            try:
                response = await self._http.get(
                    url,
                    params={"currency": "USD", "lang": "en-US"},
                    headers={"Accept": "application/json"},
                )
                raw_text = response.text.strip()
                if not raw_text:
                    if attempt == 0:
                        await asyncio.sleep(0.35)
                        continue
                    return None
                payload = response.json()
                if (
                    isinstance(payload, dict)
                    and str(payload.get("retval") or "") == "5"
                    and attempt == 0
                ):
                    await asyncio.sleep(0.35)
                    continue
                return parse_product_data_payload(
                    payload,
                    target_edition=target_edition,
                    match_edition=match_edition,
                )
            except (httpx.HTTPError, ValueError) as exc:
                if attempt == 0:
                    await asyncio.sleep(0.3)
                    continue
                logger.warning(
                    "Failed to fetch Digiseller product {pid} data: {err}",
                    pid=product_id,
                    err=str(exc),
                )
                return None
        return None

    async def _discover_hybrid_candidates(
        self,
        game_title: str,
        *,
        target_edition: str,
        match_edition: bool,
        category_id: Optional[int],
    ) -> tuple[Optional[int], list[int], str, list[dict[str, Any]]]:
        """Run Option C canonical Suggest + /games/ + Cataloguer discovery in parallel."""
        query_base = _build_search_query(game_title)

        async def _branch_game_page() -> tuple[Optional[int], list[int], list[dict[str, Any]]]:
            id_cb = await self._resolve_game_category(query_base, game_title)
            if id_cb is None:
                return None, [], []
            id_cs, items = await self._fetch_game_facet_candidates(
                id_cb,
                target_edition=target_edition,
                match_edition=match_edition,
            )
            return id_cb, id_cs, items

        game_res, cat_items = await asyncio.gather(
            _branch_game_page(),
            self._fetch_cataloguer_candidates(query_base, category_id=category_id),
        )
        id_cb, id_cs, facet_items = game_res

        # For Collection/Bundle titles containing stopwords (e.g. "Destiny 2 The Collection"),
        # Cataloguer ElasticSearch can miss items indexed without stopwords (e.g. "Destiny 2 Collection").
        if _COLLECTION_OR_BUNDLE_RE.search(normalize_title_punctuation(game_title)):
            stopword_free_q = " ".join(
                tok for tok in _WORD_RE.findall(query_base) if tok.lower() not in _STOPWORDS
            )
            if stopword_free_q and stopword_free_q.lower() != query_base.lower():
                extra_cat = await self._fetch_cataloguer_candidates(
                    stopword_free_q, category_id=category_id
                )
                if extra_cat:
                    cat_items = [*cat_items, *extra_cat]

        merged_by_id: dict[int, dict[str, Any]] = {}
        for src_item in (*facet_items, *cat_items):
            pid = _to_int(src_item.get("id"), default=0)
            if pid <= 0:
                continue
            existing = merged_by_id.get(pid)
            if existing is None:
                cloned = dict(src_item)
                alts: list[str] = []
                for k in ("name_eng", "name", "title"):
                    val = html.unescape(str(cloned.get(k) or "")).strip()
                    if val and val not in alts:
                        alts.append(val)
                cloned["_alt_titles"] = alts
                merged_by_id[pid] = cloned
            else:
                if src_item.get("from_xbox_code_facet"):
                    existing["from_xbox_code_facet"] = True
                for k in ("name_eng", "name", "title"):
                    val = html.unescape(str(src_item.get(k) or "")).strip()
                    if val and val not in existing["_alt_titles"]:
                        existing["_alt_titles"].append(val)
                if not existing.get("id_seller") and src_item.get("id_seller"):
                    existing["id_seller"] = src_item["id_seller"]
                if not existing.get("seller_name") and src_item.get("seller_name"):
                    existing["seller_name"] = src_item["seller_name"]
                if src_item.get("cnt_sell") is not None and existing.get("cnt_sell") is None:
                    existing["cnt_sell"] = src_item["cnt_sell"]

                p_old = _extract_price_usd(existing)
                p_new = _extract_price_usd(src_item)
                if p_new is not None and (p_old is None or p_new < p_old):
                    existing["price_usd"] = str(p_new)

        return id_cb, id_cs, query_base, list(merged_by_id.values())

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
        Discover and filter valid 25-digit Xbox digital keys for ``game_title``
        using Option C Hybrid discovery, ``list2`` pre-hydration, and paced ``/data``
        verification. Returns top N sorted by ``price_usd`` ascending.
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
        """Same as ``find_key_competitors`` plus detailed ``CompetitorScanStats``."""
        top_limit = limit if limit is not None else self._top_n
        target_edition = edition or extract_edition(game_title)
        stats = CompetitorScanStats()

        id_cb, id_cs, query_base, raw_candidates = await self._discover_hybrid_candidates(
            game_title,
            target_edition=target_edition,
            match_edition=match_edition,
            category_id=category_id,
        )
        stats.raw_candidates = len(raw_candidates)
        if not raw_candidates:
            self._last_discovery_meta[(game_title, target_edition)] = {
                "id_cb": id_cb,
                "id_cs": list(id_cs),
                "cataloguer_q": query_base,
                "edition": target_edition,
                "competitor_pids": [],
                "ts": datetime.now(tz=timezone.utc).isoformat(),
            }
            return [], stats

        # Stage 1: Title/Edition/Platform pre-filter
        prefiltered: list[tuple[Decimal, int, bool]] = []
        provenance_by_pid: dict[int, bool] = {}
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

            from_facet = bool(item.get("from_xbox_code_facet"))
            ok, reason = _prefilter_search_item(
                item,
                xbox_title=game_title,
                target_edition=target_edition,
                match_edition=match_edition,
                from_xbox_code_facet=from_facet,
            )
            if not ok:
                stats.prefilter_rejected += 1
                stats.rejection_reasons[reason or "prefilter_rejected"] += 1
                continue

            seen_ids.add(pid)
            provenance_by_pid[pid] = from_facet
            est_price = _extract_price_usd(item)
            if est_price is None or est_price <= Decimal("0.00"):
                est_price = Decimal("999999.00")
            prefiltered.append((est_price, pid, from_facet))

        if not prefiltered:
            self._last_discovery_meta[(game_title, target_edition)] = {
                "id_cb": id_cb,
                "id_cs": list(id_cs),
                "cataloguer_q": query_base,
                "edition": target_edition,
                "competitor_pids": [],
                "ts": datetime.now(tz=timezone.utc).isoformat(),
            }
            return [], stats

        prefiltered.sort(key=lambda pair: (pair[0], pair[1]))

        # Stage 2: Batch pre-hydrate via ONE public POST /api/products/list2 call
        top_pre_ids = [pid for _, pid, _ in prefiltered[: self._prehydrate_limit]]
        list2_map = await self.fetch_products_list2(top_pre_ids)

        ordered_for_detail: list[tuple[Decimal, int]] = []
        if list2_map:
            for est_price, pid, from_facet in prefiltered[: self._prehydrate_limit]:
                raw_l2 = list2_map.get(pid)
                if raw_l2 is None:
                    ordered_for_detail.append((est_price, pid))
                    continue

                parsed_l2 = parse_product_data_payload(
                    raw_l2,
                    target_edition=target_edition,
                    match_edition=match_edition,
                )
                if parsed_l2 is None:
                    stats.prefilter_rejected += 1
                    stats.rejection_reasons["out_of_stock"] += 1
                    continue

                ok, reason = is_valid_xbox_key_listing(
                    xbox_title=game_title,
                    xbox_edition=target_edition,
                    listing_title=parsed_l2["title"],
                    listing_description=parsed_l2["description"],
                    seller_id=parsed_l2["seller_id"],
                    match_edition=match_edition,
                    from_xbox_code_facet=from_facet,
                )
                if not ok:
                    stats.prefilter_rejected += 1
                    stats.rejection_reasons[reason or "list2_rejected"] += 1
                    continue

                ordered_for_detail.append((parsed_l2["price_usd"], pid))

            for est_price, pid, _ in prefiltered[self._prehydrate_limit :]:
                ordered_for_detail.append((est_price, pid))
        else:
            ordered_for_detail = [(est_price, pid) for est_price, pid, _ in prefiltered]

        ordered_for_detail.sort(key=lambda pair: (pair[0], pair[1]))
        candidate_ids = [pid for _, pid in ordered_for_detail[: self._max_detail_fetches]]

        # Stage 3: Paced /api/products/{id}/data hydration for full options & prices.default.USD
        valid_listings: list[CompetitorListing] = []
        effective_early_exit = max(self._early_exit_target, top_limit)
        idx = 0
        while idx < len(candidate_ids) and len(valid_listings) < effective_early_exit:
            batch_size = min(3, effective_early_exit - len(valid_listings))
            batch_ids = candidate_ids[idx : idx + batch_size]
            idx += len(batch_ids)
            stats.detail_fetched += len(batch_ids)

            details_list = await asyncio.gather(
                *(
                    self._fetch_product_data(
                        pid,
                        target_edition=target_edition,
                        match_edition=match_edition,
                    )
                    for pid in batch_ids
                )
            )

            for details in details_list:
                if details is None:
                    stats.detail_unavailable_or_unparsed += 1
                    continue

                pid = int(details["product_id"])
                ok, reason = is_valid_xbox_key_listing(
                    xbox_title=game_title,
                    xbox_edition=target_edition,
                    listing_title=details["title"],
                    listing_description=details["description"],
                    seller_id=details["seller_id"],
                    match_edition=match_edition,
                    options=details.get("options"),
                    options_text=details.get("options_text", ""),
                    from_xbox_code_facet=provenance_by_pid.get(pid, False),
                )
                if not ok:
                    stats.detail_rejected += 1
                    stats.rejection_reasons[reason or "detail_rejected"] += 1
                    continue

                valid_listings.append(
                    CompetitorListing(
                        product_id=pid,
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
                if len(valid_listings) >= effective_early_exit:
                    break

        stats.valid_total = len(valid_listings)
        valid_listings.sort(key=lambda item: (item.price_usd, -max(0, item.sales_count)))
        top_results = valid_listings[:top_limit]

        self._last_discovery_meta[(game_title, target_edition)] = {
            "id_cb": id_cb,
            "id_cs": list(id_cs),
            "cataloguer_q": query_base,
            "edition": target_edition,
            "competitor_pids": [int(c.product_id) for c in valid_listings[:8]],
            "ts": datetime.now(tz=timezone.utc).isoformat(),
        }
        return top_results, stats

    async def refresh_cached_competitors(
        self,
        game_title: str,
        *,
        edition: Optional[str],
        cache_payload: dict[str, Any],
        prefetched_list2: Optional[dict[int, dict[str, Any]]] = None,
        prefetched_pids: Optional[Sequence[int]] = None,
        pinned_pids: Optional[Sequence[int]] = None,
        excluded_pids: Optional[Sequence[int]] = None,
        limit: int = 5,
    ) -> tuple[list[CompetitorListing], dict[str, Any]]:
        """
        Fast-path competitor refresh for Vercel ``/api/cron/fast`` Repricer:
          1. Validate pinned & cached ``competitor_pids`` using pre-fetched ``list2`` metadata.
          2. Run lightweight undercut discovery against cached/pinned ``id_cb``/``id_cs``
             (``block_goods_category_2.asp``) or Cataloguer ``count=25``.
          3. Only fetch ``/api/products/{id}/data`` for unknown non-excluded candidates priced
             below/near the best known cached price (or when cached competitors went OOS),
             returning fresh sorted competitors + updated cache payload.
        """
        target_edition = edition or cache_payload.get("edition") or extract_edition(game_title)
        id_cb = _to_int(cache_payload.get("id_cb"), default=0) or None
        raw_id_cs = cache_payload.get("id_cs") or []
        id_cs = [_to_int(v, default=0) for v in raw_id_cs if _to_int(v, default=0) > 0]
        cataloguer_q = str(cache_payload.get("cataloguer_q") or _build_search_query(game_title)).strip()

        pinned_list = list(dict.fromkeys(_to_int(v, default=0) for v in (pinned_pids or ()) if _to_int(v, default=0) > 0))
        pinned_set = set(pinned_list)
        cache_excl = [_to_int(v, default=0) for v in (cache_payload.get("excluded_pids") or []) if _to_int(v, default=0) > 0]
        explicit_excl = [_to_int(v, default=0) for v in (excluded_pids or ()) if _to_int(v, default=0) > 0]
        excluded_set = (set(cache_excl) - pinned_set) | set(explicit_excl)

        cached_pids = [
            _to_int(v, default=0)
            for v in (cache_payload.get("competitor_pids") or [])
            if _to_int(v, default=0) > 0
        ]
        pids_to_check = [
            pid
            for pid in dict.fromkeys([*pinned_list, *cached_pids])
            if pid not in excluded_set
        ]

        list2_map = dict(prefetched_list2 or {})
        attempted_pids = (
            {_to_int(v, default=0) for v in prefetched_pids if _to_int(v, default=0) > 0}
            if prefetched_pids is not None
            else set()
        )
        missing_cached_pids = [
            pid for pid in pids_to_check if pid not in list2_map and pid not in attempted_pids
        ]
        list2_failed = False
        if missing_cached_pids:
            list2_map.update(await self.fetch_products_list2(missing_cached_pids))
            list2_failed = bool(self.last_list2_failed)

        valid_by_pid: dict[int, CompetitorListing] = {}
        from_facet_flag = bool(id_cs)
        own_seller_id = int(settings.DIGISELLER_SELLER_ID or 0)

        for pid in pids_to_check:
            raw_l2 = list2_map.get(pid)
            if raw_l2 is None:
                continue
            is_pinned = pid in pinned_set
            parsed = parse_product_data_payload(
                raw_l2,
                target_edition=target_edition,
                match_edition=(not is_pinned),
            )
            if parsed is None:
                continue
            if own_seller_id > 0 and parsed["seller_id"] is not None and int(parsed["seller_id"]) == own_seller_id:
                continue
            if not is_pinned:
                ok, _ = is_valid_xbox_key_listing(
                    xbox_title=game_title,
                    xbox_edition=target_edition,
                    listing_title=parsed["title"],
                    listing_description=parsed["description"],
                    seller_id=parsed["seller_id"],
                    match_edition=True,
                    from_xbox_code_facet=from_facet_flag,
                )
                if not ok:
                    continue
            valid_by_pid[pid] = CompetitorListing(
                product_id=pid,
                title=parsed["title"],
                price_usd=parsed["price_usd"],
                sales_count=parsed["sales_count"],
                positive_reviews=parsed["positive_reviews"],
                seller_name=parsed["seller_name"],
                seller_id=parsed["seller_id"],
                category_id=parsed["category_id"],
                section_id=parsed["section_id"],
                edition=extract_edition(parsed["title"]),
            )

        if list2_failed and not valid_by_pid:
            return [], {
                "id_cb": id_cb,
                "id_cs": id_cs,
                "cataloguer_q": cataloguer_q,
                "edition": target_edition,
                "competitor_pids": cached_pids[:8],
                "excluded_pids": list(dict.fromkeys([*cache_excl, *explicit_excl]))[:25],
                "ts": cache_payload.get("ts") or datetime.now(tz=timezone.utc).isoformat(),
            }

        # Lightweight 1-call undercut check using cached facets (or small cataloguer page)
        light_candidates: list[dict[str, Any]] = []
        if id_cb is not None and id_cs:
            rows_batches = await asyncio.gather(
                *(self._fetch_block_goods_rows(id_cb=id_cb, id_c=id_c, rows=24) for id_c in id_cs)
            )
            for rows in rows_batches:
                light_candidates.extend(rows)
        elif cataloguer_q:
            light_candidates.extend(
                await self._fetch_cataloguer_candidates(cataloguer_q, count=25)
            )

        cheapest_cached = (
            min(c.price_usd for c in valid_by_pid.values())
            if valid_by_pid
            else None
        )

        unknown_detail_pids: list[int] = []
        seen_unknown: set[int] = set()
        for item in light_candidates:
            pid = _to_int(item.get("id"), default=0)
            if pid <= 0 or pid in valid_by_pid or pid in excluded_set or pid in seen_unknown:
                continue
            from_facet = bool(item.get("from_xbox_code_facet"))
            ok, _ = _prefilter_search_item(
                item,
                xbox_title=game_title,
                target_edition=target_edition,
                match_edition=True,
                from_xbox_code_facet=from_facet,
            )
            if not ok:
                continue
            est = _extract_price_usd(item)
            if (
                cheapest_cached is None
                or est is None
                or est <= cheapest_cached + Decimal("0.50")
            ):
                seen_unknown.add(pid)
                unknown_detail_pids.append(pid)

        if unknown_detail_pids:
            # Keep /data fetches tightly bounded in fast repricer loop
            details_list = await asyncio.gather(
                *(
                    self._fetch_product_data(
                        pid,
                        target_edition=target_edition,
                        match_edition=True,
                    )
                    for pid in unknown_detail_pids[:4]
                )
            )
            for details in details_list:
                if details is None:
                    continue
                pid = int(details["product_id"])
                if pid in excluded_set:
                    continue
                ok, _ = is_valid_xbox_key_listing(
                    xbox_title=game_title,
                    xbox_edition=target_edition,
                    listing_title=details["title"],
                    listing_description=details["description"],
                    seller_id=details["seller_id"],
                    match_edition=True,
                    options=details.get("options"),
                    options_text=details.get("options_text", ""),
                    from_xbox_code_facet=bool(id_cs),
                )
                if not ok:
                    continue
                valid_by_pid[pid] = CompetitorListing(
                    product_id=pid,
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

        # If cache was empty or all cached competitors went OOS & light check found nothing,
        # fall back gracefully to full Option C discovery once.
        if not valid_by_pid:
            full_res = await self.find_key_competitors(
                game_title,
                edition=target_edition,
                limit=limit,
            )
            full_filtered = [c for c in full_res if c.product_id not in excluded_set]
            meta = self.get_last_discovery_meta(game_title, target_edition) or {
                "id_cb": id_cb,
                "id_cs": id_cs,
                "cataloguer_q": cataloguer_q,
                "edition": target_edition,
                "competitor_pids": [int(c.product_id) for c in full_filtered[:8]],
                "ts": datetime.now(tz=timezone.utc).isoformat(),
            }
            if cache_excl or explicit_excl:
                meta = dict(meta)
                meta["excluded_pids"] = list(dict.fromkeys([*cache_excl, *explicit_excl]))[:25]
            return full_filtered, meta

        sorted_valid = sorted(
            valid_by_pid.values(),
            key=lambda item: (item.price_usd, -max(0, item.sales_count)),
        )
        updated_meta: dict[str, Any] = {
            "id_cb": id_cb,
            "id_cs": id_cs,
            "cataloguer_q": cataloguer_q,
            "edition": target_edition,
            "competitor_pids": [int(c.product_id) for c in sorted_valid[:8]],
            "ts": datetime.now(tz=timezone.utc).isoformat(),
        }
        if cache_excl or explicit_excl:
            updated_meta["excluded_pids"] = list(dict.fromkeys([*cache_excl, *explicit_excl]))[:25]
        return sorted_valid[:limit], updated_meta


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
