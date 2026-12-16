"""
src/modules/market_scanner/xbox_catalog.py
==========================================
Module A — Microsoft US Store DisplayCatalog & Reco API client.

Fetches Top Paid and Deals lists for Xbox consoles in the US market, queries
detailed product metadata in batches, parses pricing & UTC sale end dates,
and filters out non-giftable items, virtual currency packs, and free-to-play
base games.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional, Sequence

import httpx
from loguru import logger

from src.core.schemas import XboxGameData, XboxGameInfo
from src.modules.market_scanner._editions import (
    editions_match,
    extract_edition,
    strip_edition_markers,
)
from src.modules.market_scanner._http import RateLimitedHttpClient

XBOX_BROWSE_URL = "https://www.xbox.com/en-US/games/browse"
EMERALD_BROWSE_URL = "https://emerald.xboxservices.com/xboxcomfd/browse"
RECO_COLLECTION_URL = (
    "https://reco-public.rec.mp.microsoft.com/channels/Reco/V8.0/Lists/Computed/{collection}"
)
EXPANDED_CATALOG_COLLECTIONS: tuple[str, ...] = (
    "Deal",
    "TopPaid",
    "New",
    "ComingSoon",
    "MostPlayed",
)
DISPLAYCATALOG_URL = "https://displaycatalog.mp.microsoft.com/v7.0/products"
DISPLAYCATALOG_AUTOSUGGEST_URL = (
    "https://displaycatalog.mp.microsoft.com/v7.0/productFamilies/autosuggest"
)
DEFAULT_MS_CV = "DGU1mcuYo0WMMp+F.1"
_PRELOADED_STATE_RE = re.compile(r"window\.__PRELOADED_STATE__\s*=\s*(\{.*?\});", re.DOTALL)
_MS_PRODUCT_ID_RE = re.compile(r"^[A-Z0-9]{12}$")
_WORD_TOKEN_RE = re.compile(r"[a-z0-9]+", re.IGNORECASE)
_STOPWORDS = frozenset({"the", "a", "an", "of", "and", "or", "for", "in", "on", "to", "with"})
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
_SELLER_BRACKET_NOISE_RE = re.compile(
    r"[\(\[]\s*(?:xbox[^\]\)]*|series\s*x[^\]\)]*|x\s*[/|&\s]*s|xs|win\s*10|windows|pc|eu|us|usa|"
    r"global|any\s+region|region\s*free|25[\s\-]*(?:digit|char|знач|символ)[^\]\)]*|"
    r"gift|code|codes|key|keys|ключ[^\]\)]*|сша|автовыдача)\s*[\)\]]",
    re.IGNORECASE,
)
_SELLER_PHRASE_NOISE_RE = re.compile(
    r"(?:"
    r"\bxbox\s+series\s+x\s*[/|&\s]*s\b|"
    r"\bxbox\s+series\s+[xs]\b|"
    r"\bxbox\s+one\b|"
    r"\bxbox\s+[xs]\b|"
    r"\bseries\s+x\s*[/|&\s]*s\b|"
    r"\bseries\s+xs\b|"
    r"\bseries\s+[xs]\b|"
    r"\bx\s*[/|&]\s*s\b|"
    r"\bx\s+s\b|"
    r"\bxsx\b|\bxss\b|\bxs\b|"
    r"\bseries\b|"
    r"\bxbox\b|"
    r"\bwin\s*10\b|\bwindows\b|\bpc\b(?!\s+building\b)|"
    r"\b25[\s\-]*(?:digit\w*|char\w*|знач\w*|знак\w*|символ\w*)\b|"
    r"\bdigital\s+keys?\b|\bkey\s+now\b|\bkeys?\b|"
    r"(?:digital|xbox|redeem|activation|gift)\s+codes?|\bgifts?\b|\bcodes?\b(?!\s*(?:vein|veronica|:|\-))|\bredeem\b|"
    r"\binstant\s+delivery\b|\bauto\s+delivery\b|\bany\s+region\b|\bregion\s+free\b|\bglobal\b|\busa\b|"
    r"(?<!\bof )(?<!\bamong )\b(?:eu|us)\b|"
    r"ключ\w*|цифров\w*|активац\w*|иксбокс|хбокс|сша|глобал|моментальн\w*|автовыдача|подарок|лицензион\w*|"
    r"\bкод\b|\bдля\b|\bиздани\w*\b"
    r")",
    re.IGNORECASE,
)
_POSSESSIVE_SPACE_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bassassin\s+s\b", re.IGNORECASE), "Assassin's"),
    (re.compile(r"\btom\s+clancy\s+s\b", re.IGNORECASE), "Tom Clancy's"),
)


def normalize_plati_apostrophes(title: str) -> str:
    """Normalize smart apostrophes and split Plati possessives like ``Assassin s``."""
    text = (title or "").replace("\u2019", "'").replace("\u2018", "'").replace("`", "'")
    for pat, repl in _POSSESSIVE_SPACE_RULES:
        text = pat.sub(repl, text)
    return text
_RUSSIAN_EDITION_HINTS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\bультимативн\w*(?:\s+издани\w*)?\b|\bультимейт(?:\s+издани\w*)?\b", re.IGNORECASE),
        "Ultimate Edition",
    ),
    (
        re.compile(r"\b(?:диджитал\s+)?делюкс\w*(?:\s+издани\w*)?\b", re.IGNORECASE),
        "Deluxe Edition",
    ),
    (
        re.compile(r"\bстандарт\w*(?:\s+издани\w*)?\b|\bбазов\w*\s+издани\w*\b", re.IGNORECASE),
        "Standard Edition",
    ),
    (
        re.compile(r"\bпремиум(?:\s+издани\w*)?\b", re.IGNORECASE),
        "Premium Edition",
    ),
    (
        re.compile(r"\bголд(?:\s+издани\w*)?\b|\bзолот\w*\s+издани\w*\b", re.IGNORECASE),
        "Gold Edition",
    ),
    (
        re.compile(r"\bполн\w*\s+издани\w*\b", re.IGNORECASE),
        "Complete Edition",
    ),
    (
        re.compile(r"\bлегендарн\w*\s+издани\w*\b", re.IGNORECASE),
        "Legendary Edition",
    ),
    (
        re.compile(r"\bюбилейн\w*(?:\s+издани\w*)?\b", re.IGNORECASE),
        "Anniversary Edition",
    ),
    (
        re.compile(r"\bспециальн\w*\s+издани\w*\b", re.IGNORECASE),
        "Special Edition",
    ),
)
_PARENS_ALIAS_RE = re.compile(r"[\(\[][^\]\)]+[\)\]]")
_FRANCHISE_SHORTHAND_RE: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bgta\s*(?:6|vi)\b", re.IGNORECASE), "Grand Theft Auto VI"),
    (re.compile(r"\bgta\s*(?:5|v)\b", re.IGNORECASE), "Grand Theft Auto V"),
    (re.compile(r"\brdr\s*2\b", re.IGNORECASE), "Red Dead Redemption 2"),
)
_UPPERCASE_US_NOISE_RE = re.compile(r"(?<![A-Za-z])(?:U\.S\.A?\.|US)(?![A-Za-z])")
_PREORDER_RE = re.compile(r"\bpre[\s\-]?order\b", re.IGNORECASE)

_BROWSE_LIST_PARAMS: dict[str, dict[str, str]] = {
    "Deal": {
        "Price": "OnSale",
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "MostPopular desc",
    },
    "TopPaid": {
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "MostPopular desc",
    },
    "New": {
        "Price": "5To10,10To20,20To40,40To60,60To",
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "ReleaseDate desc",
    },
    "ComingSoon": {
        "Price": "5To10,10To20,20To40,40To60,60To",
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "WishlistCountTotal desc",
    },
    "MostPlayed": {
        "Price": "10To20,20To40,40To60,60To",
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "MostPopular desc",
    },
    "BestRated": {
        "Price": "10To20,20To40,40To60,60To",
        "PlayWith": "XboxSeriesX|S,XboxOne",
        "orderby": "WishlistCountTotal desc",
    },
}

# Titles clearly identifying virtual currency / microtransaction packs / passes
_CURRENCY_OR_NON_GAME_TITLE_RE = re.compile(
    r"(?:"
    r"\bfc\s*points\b|"
    r"\bfifa\s*points\b|"
    r"\bv-?bucks\b|"
    r"\bshark\s*(?:cash\s*)?card\b|"
    r"\bmegalodon\s*shark\b|"
    r"\bcod\s*points\b|"
    r"\bcall\s*of\s*duty\s*points\b|"
    r"\bminecoins?\b|"
    r"\bapex\s*coins?\b|"
    r"\br6\s*credits?\b|"
    r"\bhelix\s*credits?\b|"
    r"\batom\s*pack\b|"
    r"\brobux\b|"
    r"\bvirtual\s*currency\b|"
    r"\bcurrency\s*pack\b|"
    r"\bcoin\s*pack\b|"
    r"\bcredit\s*pack\b|"
    r"\bgems?\s*pack\b|"
    r"\bgold\s*bars?\b|"
    r"\bvc\s*pack\b|"
    r"\b\d[\d,\s]*\s*(?:points|coins|credits|gold\s*bars|atoms|silver|zen)\b|"
    r"\bxbox\s*game\s*pass\b|"
    r"\bea\s*play\b"
    r")",
    re.IGNORECASE,
)

_EXCLUDED_PRODUCT_TYPES = frozenset(
    {"consumable", "unmanagedconsumable", "durable", "application", "pass", "movie", "tvseries"}
)
_EXCLUDED_PRODUCT_FAMILIES = frozenset(
    {"addon", "add-on", "dlc", "gamecontent", "consumable", "pass", "demo"}
)
_EXCLUDED_CATEGORIES = frozenset(
    {"consumables", "virtual currency", "currency", "add-ons", "addons", "dlc", "demos"}
)
_DLC_UPGRADE_TITLE_RE = re.compile(
    r"(?:"
    r"\b(?:edition|deluxe|ultimate|premium|gold|complete|legacy|vault|collector'?s?|digital|next[\s\-]*gen)\s+upgrade\b|"
    r"\bupgrade\s+(?:pack|bundle|pass|edition)\b|"
    r"(?::|\u2013|\u2014|-)\s*upgrade\b|"
    r"\bupgrade\s*$|"
    r"\badd[\s\-]?ons?(?:\s+(?:bundle|pack|pass))?\b|"
    r"\bdlc(?:\s+(?:pack|bundle|pass))?\b|"
    r"\b(?:season|expansion|annual|battle|character|fighterz?|year\s*\d+)\s+pass(?:\s+(?:bundle|upgrade))?\b|"
    r"\b(?:expansion|story|mission|map|weapon|car|cosmetic|starter|skin|music|character|currency|coin|vc|point)\s+pack\b|"
    r"\bexpansion\s+(?:bundle|pass|pack)\b|"
    r"\boriginal\s+soundtrack\b|\bsoundtrack\b|\bartbook\b|\bdigital\s+artbook\b|"
    r"\b(?:free\s+)?demo\b|\b(?:free\s+)?trial\b|\b(?:open|closed)\s+beta\b|\bbeta\s+access\b|\bfriend'?s?\s+pass\b"
    r")",
    re.IGNORECASE,
)
_DESC_UPGRADE_RE = re.compile(
    r"(?:"
    r"\bdoes\s+not\s+include\s+(?:the\s+)?(?:base|full|main)\s+game\b|"
    r"\bbase\s+game\s+(?:is\s+)?required\b|"
    r"\brequires\s+(?:the\s+)?(?:base|full|main)\s+game\b|"
    r"\bbase\s+game\s+sold\s+separately\b"
    r")",
    re.IGNORECASE,
)
_COLLECTION_TITLE_WORDS_RE = re.compile(
    r"\b(?:collection|trilogy|saga|anthology|edition|all[\s\-]*in[\s\-]*one|complete|franchise|duo|double|games)\b",
    re.IGNORECASE,
)
_IMAGE_PURPOSE_PRIORITY = ("BoxArt", "Poster", "BrandedKeyArt", "TitledHeroArt", "SuperHeroArt")
_FRACTIONAL_Z_RE = re.compile(r"\.(\d{6})\d+([Z+-]|$)")
_TWO_DP = Decimal("0.01")


def parse_iso_utc(raw: Optional[str]) -> Optional[datetime]:
    """
    Parse Microsoft DisplayCatalog ISO-8601 timestamps into UTC-aware datetimes.

    Handles 7-digit subseconds (``2026-12-03T10:00:00.0000000Z``) and discards
    Microsoft's far-future sentinel values (year >= 3000).
    """
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None

    # Truncate >6 fractional second digits so datetime.fromisoformat succeeds
    text = _FRACTIONAL_Z_RE.sub(r".\1\2", text)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        logger.debug("Unparseable ISO timestamp from DisplayCatalog: {raw!r}", raw=raw)
        return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    # MS permanent/non-expiring availabilities use 9998-12-30 or 9999-12-31
    if dt.year >= 3000:
        return None
    return dt


def _to_decimal_2dp(value: Any) -> Decimal:
    """Safely convert numeric catalog prices to 2dp Decimal."""
    if value is None:
        return Decimal("0.00")
    return Decimal(str(value)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _extract_title(product: dict[str, Any]) -> str:
    """Extract the en-US (or first available) localized product title."""
    loc_props = product.get("LocalizedProperties") or []
    for prop in loc_props:
        if isinstance(prop, dict):
            title = prop.get("ProductTitle") or prop.get("ShortTitle") or prop.get("Title")
            if title and isinstance(title, str) and title.strip():
                return title.strip()
    return str(product.get("ProductTitle") or "").strip()


def _extract_cover_image(product: dict[str, Any]) -> Optional[str]:
    """Select the highest-priority cover art URI from LocalizedProperties.Images."""
    loc_props = product.get("LocalizedProperties") or []
    if not loc_props or not isinstance(loc_props[0], dict):
        return None
    images = loc_props[0].get("Images") or []
    by_purpose: dict[str, str] = {}
    fallback_uri: Optional[str] = None

    for img in images:
        if not isinstance(img, dict):
            continue
        uri = img.get("Uri")
        if not uri or not isinstance(uri, str):
            continue
        uri = f"https:{uri}" if uri.startswith("//") else uri
        if fallback_uri is None:
            fallback_uri = uri
        purpose = img.get("ImagePurpose")
        if isinstance(purpose, str) and purpose not in by_purpose:
            by_purpose[purpose] = uri

    for purpose in _IMAGE_PURPOSE_PRIORITY:
        if purpose in by_purpose:
            return by_purpose[purpose]
    return fallback_uri


def is_dlc_or_upgrade_title(title: str) -> bool:
    """Return True if a title clearly identifies a DLC, upgrade add-on, pass, demo, or currency pack."""
    clean = normalize_plati_apostrophes(title or "").strip()
    if not clean:
        return False
    return bool(_DLC_UPGRADE_TITLE_RE.search(clean) or _CURRENCY_OR_NON_GAME_TITLE_RE.search(clean))


def is_dlc_or_upgrade_product(product: dict[str, Any], title: Optional[str] = None) -> bool:
    """
    Deterministic Microsoft DisplayCatalog guard rejecting DLCs, upgrade add-ons,
    demos/trials, season passes, currency packs, and non-base-game expansion bundles
    while keeping genuine full-game editions and bundles (with primary game SKUs).
    """
    product_type = (product.get("ProductType") or "").strip().lower()
    product_kind = (product.get("ProductKind") or "").strip().lower()
    product_family = (product.get("ProductFamily") or "").strip().lower()

    if product_type in _EXCLUDED_PRODUCT_TYPES:
        return True
    if product_type and product_type not in ("game", "bundle"):
        return True
    if product_kind in _EXCLUDED_PRODUCT_TYPES or product_kind == "gamecontent":
        return True
    if product_kind and product_kind not in ("game", "bundle"):
        return True
    if product_family in _EXCLUDED_PRODUCT_FAMILIES:
        return True

    props = product.get("Properties") or {}
    if isinstance(props, dict):
        if props.get("IsDemo") is True or props.get("IsTrial") is True:
            return True
        category = str(props.get("Category") or "").strip().lower()
        categories = [str(c).strip().lower() for c in (props.get("Categories") or [])]
        if category in _EXCLUDED_CATEGORIES or any(c in _EXCLUDED_CATEGORIES for c in categories):
            return True

    candidate_titles: list[str] = []
    if title and title.strip():
        candidate_titles.append(title.strip())
    extracted = _extract_title(product)
    if extracted:
        candidate_titles.append(extracted)
    for raw_key in ("DisplayTitle", "ProductTitle"):
        val = product.get(raw_key)
        if isinstance(val, str) and val.strip():
            candidate_titles.append(val.strip())

    desc_chunks: list[str] = []
    for prop in product.get("LocalizedProperties") or []:
        if not isinstance(prop, dict):
            continue
        for k in ("ProductTitle", "ShortTitle", "DisplayTitle"):
            v = prop.get(k)
            if isinstance(v, str) and v.strip():
                candidate_titles.append(v.strip())
        for dk in ("ShortDescription", "ProductDescription", "Description"):
            dv = prop.get(dk)
            if isinstance(dv, str) and dv.strip():
                desc_chunks.append(dv.strip())

    bundled_entries: list[dict[str, Any]] = []
    top_bundled = product.get("BundledSkus")
    if isinstance(top_bundled, list):
        bundled_entries.extend(b for b in top_bundled if isinstance(b, dict))

    for dsku in product.get("DisplaySkuAvailabilities") or []:
        if not isinstance(dsku, dict):
            continue
        if isinstance(dsku.get("BundledSkus"), list):
            bundled_entries.extend(b for b in dsku["BundledSkus"] if isinstance(b, dict))
        sku = dsku.get("Sku")
        if not isinstance(sku, dict):
            continue
        sku_type = str(sku.get("SkuType") or "").strip().lower()
        if sku_type == "trial":
            return True
        sku_props = sku.get("Properties") or {}
        if isinstance(sku_props, dict):
            if sku_props.get("IsDemo") is True or sku_props.get("IsTrial") is True:
                return True
            if isinstance(sku_props.get("BundledSkus"), list):
                bundled_entries.extend(b for b in sku_props["BundledSkus"] if isinstance(b, dict))
        if isinstance(sku.get("BundledSkus"), list):
            bundled_entries.extend(b for b in sku["BundledSkus"] if isinstance(b, dict))
        for sk_key in ("DisplayTitle", "SkuTitle"):
            sv = sku.get(sk_key)
            if isinstance(sv, str) and sv.strip():
                candidate_titles.append(sv.strip())
        for slp in sku.get("LocalizedProperties") or []:
            if not isinstance(slp, dict):
                continue
            for lk in ("SkuTitle", "SkuDisplayName", "DisplayTitle", "ProductTitle"):
                lv = slp.get(lk)
                if isinstance(lv, str) and lv.strip():
                    candidate_titles.append(lv.strip())
            sdv = slp.get("SkuDescription")
            if isinstance(sdv, str) and sdv.strip():
                desc_chunks.append(sdv.strip())

    for cand_t in candidate_titles:
        if is_dlc_or_upgrade_title(cand_t):
            return True

    if desc_chunks and _DESC_UPGRADE_RE.search(" ".join(desc_chunks)):
        return True

    main_title = candidate_titles[0] if candidate_titles else (title or "")
    if bundled_entries:
        has_primary_sku = any(b.get("IsPrimary") is True for b in bundled_entries)
        if not has_primary_sku:
            if re.search(r"\b(?:bundle|pack)\b", main_title, re.IGNORECASE) and not _COLLECTION_TITLE_WORDS_RE.search(
                main_title
            ):
                return True

    return False


def _is_non_game_or_currency(product: dict[str, Any], title: str) -> bool:
    """Return True if product is a virtual currency pack, consumable, DLC, upgrade, or non-game."""
    return is_dlc_or_upgrade_product(product, title)


def _supports_xbox_console(sku: dict[str, Any], availability: dict[str, Any]) -> bool:
    """
    Verify Xbox console support when platform metadata is present.

    Rejects PC-only items (e.g. AllowedPlatforms = ["Windows.Desktop"] only).
    """
    platforms: set[str] = set()

    conditions = availability.get("Conditions") or {}
    client_conds = conditions.get("ClientConditions") or {}
    for plat in client_conds.get("AllowedPlatforms") or []:
        if isinstance(plat, dict) and plat.get("PlatformName"):
            platforms.add(str(plat["PlatformName"]))
        elif isinstance(plat, str):
            platforms.add(plat)

    sku_props = sku.get("Properties") or {}
    for pkg in sku_props.get("Packages") or []:
        if not isinstance(pkg, dict):
            continue
        for dep in pkg.get("PlatformDependencies") or []:
            if isinstance(dep, dict) and dep.get("PlatformName"):
                platforms.add(str(dep["PlatformName"]))

    if not platforms:
        # Minimal payloads without explicit platform lists are allowed if ProductType is Game
        return True

    return any("windows.xbox" in p.lower() or "xbox" in p.lower() for p in platforms)


def _is_giftable_availability(
    sku: dict[str, Any],
    availability: dict[str, Any],
    *,
    sku_has_gift_action: bool = False,
) -> bool:
    """
    Check whether a SKU availability can be purchased as a US Xbox gift.

    Note: Microsoft DisplayCatalog commonly splits ``"Purchase"`` and ``"Gift"``
    into separate ``Availabilities`` entries under the same SKU, with
    ``Sku.Properties.IsGiftable`` omitted (``None``). ``sku_has_gift_action``
    accounts for that split layout while still rejecting non-giftable SKUs.
    """
    sku_props = sku.get("Properties") or {}
    if sku_props.get("IsTrial") is True or str(sku.get("SkuType") or "").lower() == "trial":
        return False

    explicit_giftable = sku_props.get("IsGiftable")
    if explicit_giftable is False:
        return False

    # Exclude Game Pass / EA Play member-only discounts
    if availability.get("Remediations") or availability.get("RemediationRequired") is True:
        return False

    actions = {str(a).strip() for a in (availability.get("Actions") or []) if a}
    if actions:
        if "Purchase" not in actions and "Gift" not in actions:
            return False
        if "Gift" not in actions and not sku_has_gift_action and explicit_giftable is not True:
            return False

    return True


def _select_best_giftable_offer(
    product: dict[str, Any],
) -> Optional[tuple[Decimal, Optional[Decimal], bool, Optional[datetime]]]:
    """
    Inspect DisplaySkuAvailabilities and extract the lowest valid US cash gift offer.

    Returns:
        (us_list_price_usd, us_sale_price_usd, is_on_sale, sale_end_at)
        or None if no paid giftable Xbox offer exists (e.g. F2P or non-giftable).
    """
    candidates: list[tuple[int, Decimal, Optional[Decimal], bool, Optional[datetime]]] = []
    sku_avail_list = product.get("DisplaySkuAvailabilities") or []

    for entry in sku_avail_list:
        if not isinstance(entry, dict):
            continue
        sku = entry.get("Sku") or {}
        availabilities = entry.get("Availabilities") or []

        # Prefer Full SKUs over other SKU types
        sku_type = str(sku.get("SkuType") or "").lower()
        sku_priority = 0 if sku_type in ("full", "") else 1

        # Detect if any non-remediation Xbox availability on this SKU permits Gift
        sku_has_gift_action = any(
            isinstance(av, dict)
            and _supports_xbox_console(sku, av)
            and not av.get("Remediations")
            and av.get("RemediationRequired") is not True
            and "Gift" in {str(a).strip() for a in (av.get("Actions") or []) if a}
            and _to_decimal_2dp(((av.get("OrderManagementData") or {}).get("Price") or {}).get("ListPrice"))
            > Decimal("0.00")
            for av in availabilities
        )

        for av in availabilities:
            if not isinstance(av, dict):
                continue
            if not _supports_xbox_console(sku, av):
                continue
            if not _is_giftable_availability(sku, av, sku_has_gift_action=sku_has_gift_action):
                continue

            order_mgmt = av.get("OrderManagementData") or {}
            price_obj = order_mgmt.get("Price") or {}
            currency = str(price_obj.get("CurrencyCode") or "USD").upper()
            if currency != "USD":
                continue

            raw_list_price = _to_decimal_2dp(price_obj.get("ListPrice"))
            raw_msrp = _to_decimal_2dp(price_obj.get("MSRP"))

            # Free-to-play / $0.00 offers cannot be profitably gifted
            if raw_list_price <= Decimal("0.00"):
                continue

            regular_price = raw_msrp if raw_msrp > Decimal("0.00") else raw_list_price
            is_on_sale = raw_list_price < regular_price
            sale_price = raw_list_price if is_on_sale else None

            conditions = av.get("Conditions") or {}
            sale_end_at = parse_iso_utc(conditions.get("EndDate")) if is_on_sale else None

            candidates.append(
                (sku_priority, regular_price, sale_price, is_on_sale, sale_end_at)
            )

    if not candidates:
        return None

    # Pick Full SKU first, then lowest active cost
    candidates.sort(key=lambda item: (item[0], item[2] if item[2] is not None else item[1]))
    _, regular_price, sale_price, is_on_sale, sale_end_at = candidates[0]
    return regular_price, sale_price, is_on_sale, sale_end_at


def parse_displaycatalog_product(product: dict[str, Any]) -> Optional[XboxGameData]:
    """
    Parse one DisplayCatalog ``Product`` dict into ``XboxGameData``.

    Returns ``None`` if the product is not an Xbox console giftable paid game
    (e.g. virtual currency packs, F2P games, PC-only items, or non-giftable SKUs).
    """
    if not isinstance(product, dict):
        return None

    product_id = str(product.get("ProductId") or "").strip().upper()
    if not product_id:
        return None

    title = _extract_title(product)
    if not title:
        return None

    if _is_non_game_or_currency(product, title):
        logger.debug("Excluding non-game/currency item: {pid} ({title})", pid=product_id, title=title)
        return None

    offer = _select_best_giftable_offer(product)
    if offer is None:
        logger.debug(
            "Excluding non-giftable / non-Xbox / F2P item: {pid} ({title})",
            pid=product_id,
            title=title,
        )
        return None

    list_price, sale_price, is_on_sale, sale_end_at = offer
    edition = extract_edition(title)
    cover_url = _extract_cover_image(product)

    return XboxGameData(
        product_id=product_id,
        title=title,
        edition=edition,
        us_list_price_usd=list_price,
        us_sale_price_usd=sale_price,
        is_on_sale=is_on_sale,
        sale_end_at=sale_end_at,
        cover_image_url=cover_url,
        is_giftable=True,
    )


def _clean_autosuggest_query(title: str) -> str:
    """
    Normalize Russian edition hints (``Стандартное`` -> ``Standard``,
    ``Ультимативное`` -> ``Ultimate``, ``Делюкс`` -> ``Deluxe``), restore
    possessive apostrophes (``Assassin s`` -> ``Assassin's``), and strip
    Plati/Digiseller platform, key, region, and Cyrillic noise for en-US autosuggest.
    """
    cleaned = normalize_plati_apostrophes(title).replace("™", "").replace("®", "").replace("©", "")
    for pat, english_edition in _RUSSIAN_EDITION_HINTS:
        cleaned = pat.sub(f" {english_edition} ", cleaned)
    cleaned = _SELLER_BRACKET_NOISE_RE.sub(" ", cleaned)
    cleaned = re.sub(r"[|•/]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned)
    cleaned = _SELLER_PHRASE_NOISE_RE.sub(" ", cleaned)
    cleaned = _UPPERCASE_US_NOISE_RE.sub(" ", cleaned)
    # Strip leftover Cyrillic words (typically Russian marketing suffixes)
    cleaned = re.sub(r"[\u0400-\u04FF]+", " ", cleaned)
    cleaned = re.sub(r"\bedition\s+edition\b", "Edition", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(
        r"\s+&\s+(?=(?:Standard|Deluxe|Ultimate|Gold|Premium|Complete|Legendary|Special|Anniversary)?\s*Edition\b)",
        " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r"(?:^|\s)&(?=\s|$)", lambda m: " " if m.group(0).startswith(" ") else "", cleaned) if re.search(r"^\s*&|&\s*$", cleaned) else cleaned
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" :-–—|/,&.")
    return cleaned or re.sub(r"\s+", " ", normalize_plati_apostrophes(title)).strip()


def _extract_reco_public_ids(payload: Any) -> list[str]:
    """Extract unique 12-char ProductIds from a Microsoft Reco V8.0 JSON response."""
    if not isinstance(payload, dict):
        return []
    collected: list[str] = []
    seen: set[str] = set()

    for key in ("Items", "Products"):
        items = payload.get(key)
        if not isinstance(items, list):
            continue
        for entry in items:
            if isinstance(entry, dict):
                pid = str(
                    entry.get("Id")
                    or entry.get("ProductId")
                    or entry.get("productId")
                    or ""
                ).strip().upper()
            else:
                pid = str(entry).strip().upper()
            if _MS_PRODUCT_ID_RE.fullmatch(pid) and pid not in seen:
                seen.add(pid)
                collected.append(pid)

    big_ids = payload.get("BigIds")
    if isinstance(big_ids, list):
        for raw_pid in big_ids:
            pid = str(raw_pid).strip().upper()
            if _MS_PRODUCT_ID_RE.fullmatch(pid) and pid not in seen:
                seen.add(pid)
                collected.append(pid)
    return collected


def _extract_autosuggest_product_ids(payload: Any) -> list[str]:
    """Extract unique 12-char ProductIds from a DisplayCatalog autosuggest JSON payload."""
    if not isinstance(payload, dict):
        return []

    raw_products: list[dict[str, Any]] = []
    results = payload.get("Results")
    if isinstance(results, list):
        for group in results:
            if not isinstance(group, dict):
                continue
            prods = group.get("Products") or []
            if isinstance(prods, list):
                raw_products.extend(p for p in prods if isinstance(p, dict))

    for top_key in ("Products", "Items"):
        top_items = payload.get(top_key)
        if isinstance(top_items, list):
            raw_products.extend(p for p in top_items if isinstance(p, dict))

    collected: list[str] = []
    seen: set[str] = set()
    for item in raw_products:
        pid = str(
            item.get("ProductId") or item.get("productId") or item.get("Id") or ""
        ).strip().upper()
        if _MS_PRODUCT_ID_RE.fullmatch(pid) and pid not in seen:
            seen.add(pid)
            collected.append(pid)
    return collected


def _normalized_base_tokens(title: str) -> list[str]:
    cleaned = strip_edition_markers(_clean_autosuggest_query(title)).lower()
    raw = _WORD_TOKEN_RE.findall(cleaned)
    meaningful = [tok for tok in raw if tok not in _STOPWORDS]
    return meaningful if meaningful else raw


def _digit_signature(tokens: Sequence[str]) -> set[str]:
    digits = {tok for tok in tokens if tok.isdigit()}
    for tok in tokens:
        mapped = _ROMAN_TO_DIGIT.get(tok)
        if mapped is not None:
            digits.add(mapped)
    return digits


def _score_xbox_match(
    query_title: str,
    target_edition: str,
    candidate: XboxGameData,
) -> Optional[tuple[int, int, int, float, int]]:
    """
    Score a hydrated ``XboxGameData`` candidate against ``query_title`` and ``target_edition``.
    Also evaluates parenthetical alias-stripped forms (e.g. ``Grand Theft Auto VI (GTA 6)``)
    and common franchise shorthands while enforcing digit & edition alignment.
    """
    if not editions_match(target_edition, candidate.title):
        return None
    if is_dlc_or_upgrade_title(candidate.title) and not is_dlc_or_upgrade_title(query_title):
        return None

    c_tokens = _normalized_base_tokens(candidate.title)
    if not c_tokens:
        return None
    c_set = set(c_tokens)
    c_digits = _digit_signature(c_tokens)

    query_variants: list[str] = [query_title]
    no_paren = re.sub(r"\s+", " ", _PARENS_ALIAS_RE.sub(" ", query_title)).strip(" :-–—|/,&.")
    if no_paren and no_paren not in query_variants:
        query_variants.append(no_paren)
    for pat, expanded in _FRANCHISE_SHORTHAND_RE:
        if pat.search(query_title) and expanded not in query_variants:
            query_variants.append(expanded)

    if _PREORDER_RE.search(candidate.title) and not _PREORDER_RE.search(query_title):
        return None

    cand_edition = (candidate.edition or extract_edition(candidate.title)).strip()
    exact_edition = 1 if cand_edition.lower() == target_edition.lower() else 0

    best: Optional[tuple[int, int, int, float, int]] = None
    for variant in query_variants:
        q_tokens = _normalized_base_tokens(variant)
        if not q_tokens:
            continue
        if _digit_signature(q_tokens) != c_digits:
            continue

        q_set = set(q_tokens)
        overlap = len(q_set & c_set)
        if overlap == 0:
            continue

        recall = overlap / len(q_set)
        precision = overlap / len(c_set)
        if recall < 0.75 or precision < 0.5:
            continue

        f1 = (2.0 * overlap) / (len(q_set) + len(c_set))
        exact_base = 1 if q_set == c_set else 0
        ordered_bonus = 1 if q_tokens == c_tokens else 0
        score = (exact_base, exact_edition, ordered_bonus, round(f1, 6), -len(c_tokens))
        if best is None or score > best:
            best = score

    return best


class XboxCatalogClient:
    """Async client for Microsoft Store US Reco & DisplayCatalog v7.0 APIs."""

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        max_items_per_list: int = 200,
        batch_size: int = 20,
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
        self._max_items_per_list = max(1, max_items_per_list)
        self._batch_size = max(1, min(batch_size, 20))

    @staticmethod
    def _extract_browse_channel(
        response: httpx.Response,
    ) -> tuple[Optional[str], list[dict[str, Any]], Optional[str]]:
        """
        Extract ``(channel_key, product_entries, encoded_ct)`` from an Xbox Store
        browse HTML page (``window.__PRELOADED_STATE__``) or JSON channel payload.
        """
        text = response.text.strip()
        if text.startswith("{"):
            state = response.json()
            if "Items" in state or "Products" in state:
                items = state.get("Items") or state.get("Products") or []
                return None, items, None
            channels = state.get("channels") or (state.get("core2") or {}).get("channels", {}).get("channelData", {})
        else:
            match = _PRELOADED_STATE_RE.search(text)
            if not match:
                return None, [], None
            state = json.loads(match.group(1))
            channels = (state.get("core2") or {}).get("channels", {}).get("channelData", {})

        for channel_key, channel_val in channels.items():
            if not isinstance(channel_val, dict):
                continue
            data = channel_val.get("data") if "data" in channel_val else channel_val
            if not isinstance(data, dict):
                continue
            products = data.get("products") or []
            encoded_ct = data.get("encodedCT")
            return channel_key, products, encoded_ct

        return None, [], None

    async def fetch_reco_product_ids(
        self,
        list_name: str,
        *,
        max_items: Optional[int] = None,
        max_pages: Optional[int] = None,
        timeout_s: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> list[str]:
        """
        Fetch Xbox US game product IDs from Microsoft Store Browse + Emerald API.

        Supports ``list_name`` values ``"Deal"`` (active Xbox console sales) and
        ``"TopPaid"`` (most popular console games), paginating via Emerald
        ``encodedCT`` tokens up to ``max_items`` (or ``max_items_per_list``) and
        ``max_pages`` when specified.
        """
        item_limit = max(1, int(max_items)) if max_items is not None else self._max_items_per_list
        browse_params = _BROWSE_LIST_PARAMS.get(
            list_name,
            {"PlayWith": "XboxSeriesX|S,XboxOne", "orderby": "MostPopular desc"},
        )
        response = await self._http.get(
            XBOX_BROWSE_URL,
            params=browse_params,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Accept": "text/html,application/json",
            },
            timeout_s=timeout_s,
            max_retries=max_retries,
        )
        channel_key, items, encoded_ct = self._extract_browse_channel(response)
        pages_fetched = 1

        collected: list[str] = []
        seen: set[str] = set()

        def _append_items(entries: list[Any]) -> None:
            for item in entries:
                if isinstance(item, dict):
                    pid = str(
                        item.get("productId") or item.get("Id") or item.get("ProductId") or ""
                    ).strip().upper()
                else:
                    pid = str(item).strip().upper()
                if pid and pid not in seen and len(collected) < item_limit:
                    seen.add(pid)
                    collected.append(pid)

        _append_items(items)

        while (
            encoded_ct
            and channel_key
            and len(collected) < item_limit
            and (max_pages is None or pages_fetched < max_pages)
        ):
            em_resp = await self._http.post(
                EMERALD_BROWSE_URL,
                params={"locale": "en-US"},
                headers={
                    "x-ms-api-version": "1.1",
                    "Content-Type": "application/json",
                    "ms-cv": DEFAULT_MS_CV,
                },
                json={
                    "ChannelKeyToBeUsedInResponse": channel_key,
                    "EncodedCT": encoded_ct,
                    "Filters": "e30=",
                    "ReturnFilters": False,
                },
                timeout_s=timeout_s,
                max_retries=max_retries,
            )
            pages_fetched += 1
            _, next_items, encoded_ct = self._extract_browse_channel(em_resp)
            if not next_items:
                break
            _append_items(next_items)

        logger.info("Xbox Browse {list_name}: collected {n} unique IDs", list_name=list_name, n=len(collected))
        return collected

    async def fetch_products_by_ids(
        self,
        product_ids: Sequence[str],
        *,
        timeout_s: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> list[XboxGameData]:
        """Fetch DisplayCatalog metadata in batches of 20 and filter to giftable Xbox games."""
        unique_ids = list(dict.fromkeys(pid.strip().upper() for pid in product_ids if pid and pid.strip()))
        if not unique_ids:
            return []

        chunks = [
            unique_ids[idx : idx + self._batch_size]
            for idx in range(0, len(unique_ids), self._batch_size)
        ]
        responses = await asyncio.gather(
            *(
                self._http.get(
                    DISPLAYCATALOG_URL,
                    params={
                        "bigIds": ",".join(chunk),
                        "market": "US",
                        "languages": "en-US",
                        "MS-CV": DEFAULT_MS_CV,
                    },
                    timeout_s=timeout_s,
                    max_retries=max_retries,
                )
                for chunk in chunks
            )
        )

        games: list[XboxGameData] = []
        for response in responses:
            payload = response.json()
            products = payload.get("Products") or []

            for product in products:
                parsed = parse_displaycatalog_product(product)
                if parsed is not None:
                    games.append(parsed)

        return games

    async def fetch_deals_and_top_games(
        self,
        deals_only: bool = False,
        max_items: int = 60,
    ) -> list[XboxGameData]:
        """
        Fetch Xbox US Deals (and optionally Top Paid) lists, hydrate via DisplayCatalog,
        and return deduplicated console-giftable paid games.

        When ``deals_only=True``, fetches only the ``"Deal"`` list (capped at
        ``max_items``, max 2 pages, 8s HTTP timeout, ``max_retries<=1``).
        """
        bounded_items = max(1, int(max_items))
        if deals_only:
            effective_timeout = (
                min(self._http._timeout_s, 8.0) if self._http._timeout_s > 0 else 8.0
            )
            effective_retries = min(self._http._max_retries, 1)
            deal_ids = await self.fetch_reco_product_ids(
                "Deal",
                max_items=bounded_items,
                max_pages=2,
                timeout_s=effective_timeout,
                max_retries=effective_retries,
            )
            combined_ids = list(dict.fromkeys(deal_ids))[:bounded_items]
            games = await self.fetch_products_by_ids(
                combined_ids,
                timeout_s=effective_timeout,
                max_retries=effective_retries,
            )
        else:
            per_list_limit = min(self._max_items_per_list, bounded_items)
            deal_ids, top_ids = await asyncio.gather(
                self.fetch_reco_product_ids("Deal", max_items=per_list_limit),
                self.fetch_reco_product_ids("TopPaid", max_items=per_list_limit),
            )
            combined_ids = list(dict.fromkeys([*deal_ids, *top_ids]))[:bounded_items]
            games = await self.fetch_products_by_ids(combined_ids)

        logger.info(
            "Fetched {count} valid giftable Xbox US games from {total} candidates (deals_only={deals_only})",
            count=len(games),
            total=len(combined_ids),
            deals_only=deals_only,
        )
        return games

    async def _fetch_reco_public_ids(
        self,
        collection: str,
        *,
        max_items: int = 100,
    ) -> list[str]:
        """Query ``reco-public.rec.mp.microsoft.com`` collection, returning [] on DNS/HTTP failure."""
        url = RECO_COLLECTION_URL.format(collection=collection)
        try:
            resp = await self._http.get(
                url,
                params={
                    "Market": "us",
                    "Language": "en",
                    "ItemTypes": "Game",
                    "deviceFamily": "Windows.Xbox",
                    "count": max(1, int(max_items)),
                    "skipitems": 0,
                },
                headers={"Accept": "application/json"},
                timeout_s=4.0,
                max_retries=0,
            )
            return _extract_reco_public_ids(resp.json())[: max(1, int(max_items))]
        except (httpx.HTTPError, ValueError) as exc:
            logger.debug(
                "reco-public collection {col} unavailable ({err}); will fall back to Xbox Browse.",
                col=collection,
                err=exc,
            )
            return []

    async def fetch_expanded_catalog(
        self,
        *,
        collections: Sequence[str] = EXPANDED_CATALOG_COLLECTIONS,
        max_items_per_collection: int = 100,
        max_items: Optional[int] = None,
        min_price_usd: Decimal | float | str = Decimal("4.99"),
    ) -> list[XboxGameData]:
        """
        Query Xbox US ``Deal``, ``TopPaid``, ``New``, ``ComingSoon``, and ``MostPlayed``
        collections (trying ``reco-public.rec.mp.microsoft.com`` first and falling back
        to ``Xbox Browse + Emerald``), deduplicate, hydrate via DisplayCatalog v7.0,
        and filter to giftable SKUs >= ``min_price_usd`` (default ``$4.99``).
        """
        per_col = max(1, int(max_items_per_collection))
        min_price = Decimal(str(min_price_usd))
        effective_timeout = (
            min(self._http._timeout_s, 8.0) if self._http._timeout_s > 0 else 8.0
        )
        effective_retries = min(self._http._max_retries, 1)

        async def _collect_one(col: str) -> list[str]:
            ids = await self._fetch_reco_public_ids(col, max_items=per_col)
            if ids:
                return ids
            try:
                return await self.fetch_reco_product_ids(
                    col,
                    max_items=per_col,
                    max_pages=2,
                    timeout_s=effective_timeout,
                    max_retries=effective_retries,
                )
            except (httpx.HTTPError, ValueError) as exc:
                logger.debug("Expanded catalog fallback failed for {}: {}", col, exc)
                return []

        per_col_ids = await asyncio.gather(*(_collect_one(col) for col in collections))
        combined_ids: list[str] = []
        seen_ids: set[str] = set()
        max_batch_len = max((len(b) for b in per_col_ids), default=0)
        for idx in range(max_batch_len):
            for batch in per_col_ids:
                if idx >= len(batch):
                    continue
                clean_pid = batch[idx].strip().upper()
                if clean_pid and clean_pid not in seen_ids:
                    seen_ids.add(clean_pid)
                    combined_ids.append(clean_pid)
        if max_items is not None:
            combined_ids = combined_ids[: max(1, int(max_items))]

        if not combined_ids:
            return []

        hydrated = await self.fetch_products_by_ids(
            combined_ids,
            timeout_s=effective_timeout,
            max_retries=effective_retries,
        )
        filtered: list[XboxGameData] = []
        seen_games: set[str] = set()
        for game in hydrated:
            if game.product_id in seen_games or not game.is_giftable:
                continue
            effective_price = (
                game.us_sale_price_usd
                if game.is_on_sale and game.us_sale_price_usd is not None
                else game.us_list_price_usd
            )
            if effective_price < min_price:
                continue
            seen_games.add(game.product_id)
            filtered.append(game)

        logger.info(
            "Expanded Xbox catalog: {count} giftable >=${min_p} games from {total} unique IDs across {cols}",
            count=len(filtered),
            min_p=f"{min_price:.2f}",
            total=len(combined_ids),
            cols=list(collections),
        )
        return filtered

    async def _fetch_autosuggest_ids(self, query_text: str) -> list[str]:
        if not query_text.strip():
            return []
        response = await self._http.get(
            DISPLAYCATALOG_AUTOSUGGEST_URL,
            params={
                "market": "US",
                "languages": "en-US",
                "productFamilyNames": "Games",
                "query": query_text.strip(),
                "MS-CV": DEFAULT_MS_CV,
            },
            headers={"Accept": "application/json"},
        )
        return _extract_autosuggest_product_ids(response.json())

    async def fetch_product_metadata_relaxed(
        self,
        product_id: str,
    ) -> Optional[XboxGameData]:
        """
        Fetch DisplayCatalog metadata for a manually linked 12-char Xbox Product ID,
        falling back gracefully to pre-order / non-giftable US price metadata if the
        strict giftable filter excludes an upcoming release.
        """
        pid = product_id.strip().upper()
        if not pid:
            return None

        response = await self._http.get(
            DISPLAYCATALOG_URL,
            params={
                "bigIds": pid,
                "market": "US",
                "languages": "en-US",
                "MS-CV": DEFAULT_MS_CV,
            },
        )
        payload = response.json()
        products = payload.get("Products") or []
        if not products or not isinstance(products[0], dict):
            return None

        raw_prod = next(
            (
                p
                for p in products
                if isinstance(p, dict)
                and str(p.get("ProductId") or "").strip().upper() == pid
            ),
            products[0],
        )
        strict = parse_displaycatalog_product(raw_prod)
        if strict is not None:
            return strict

        title = _extract_title(raw_prod)
        if not title:
            return None
        cover_url = _extract_cover_image(raw_prod)
        list_price = Decimal("0.00")
        sale_price: Optional[Decimal] = None
        is_on_sale = False
        sale_end_at: Optional[datetime] = None

        for entry in raw_prod.get("DisplaySkuAvailabilities") or []:
            if not isinstance(entry, dict):
                continue
            for av in entry.get("Availabilities") or []:
                if not isinstance(av, dict):
                    continue
                price_obj = ((av.get("OrderManagementData") or {}).get("Price")) or {}
                if str(price_obj.get("CurrencyCode") or "USD").upper() != "USD":
                    continue
                lp = _to_decimal_2dp(price_obj.get("ListPrice"))
                msrp = _to_decimal_2dp(price_obj.get("MSRP"))
                if lp <= Decimal("0.00") and msrp <= Decimal("0.00"):
                    continue
                reg = msrp if msrp > Decimal("0.00") else lp
                if lp > Decimal("0.00") and lp < reg:
                    list_price = reg
                    sale_price = lp
                    is_on_sale = True
                    sale_end_at = parse_iso_utc((av.get("Conditions") or {}).get("EndDate"))
                else:
                    list_price = reg
                break
            if list_price > Decimal("0.00"):
                break

        return XboxGameData(
            product_id=pid,
            title=title,
            edition=extract_edition(title),
            us_list_price_usd=list_price,
            us_sale_price_usd=sale_price,
            is_on_sale=is_on_sale,
            sale_end_at=sale_end_at,
            cover_image_url=cover_url,
            is_giftable=False,
        )

    async def search_xbox_product_by_title(
        self,
        title: str,
        edition: Optional[str] = None,
    ) -> Optional[XboxGameData]:
        """
        Search Microsoft's public US autosuggest endpoint for ``title``, hydrate
        candidate 12-char ProductIds via DisplayCatalog, and return the best
        title + edition match.
        """
        raw_title = (title or "").strip()
        if not raw_title:
            return None

        target_edition = (edition or "").strip() or extract_edition(raw_title)
        clean_full = _clean_autosuggest_query(raw_title)
        clean_base = strip_edition_markers(clean_full) or clean_full
        no_paren_base = (
            re.sub(r"\s+", " ", _PARENS_ALIAS_RE.sub(" ", clean_base)).strip(" :-–—|/,&.")
            or clean_base
        )

        queries: list[str] = []

        def _add_query(q_val: str) -> None:
            q_clean = re.sub(r"\s+", " ", q_val).strip(" :-–—|/,&.")
            if q_clean and q_clean not in queries:
                queries.append(q_clean)

        if target_edition.lower() != "standard":
            _add_query(f"{no_paren_base} {target_edition}")
            if target_edition.lower() in clean_full.lower():
                _add_query(clean_full)
        _add_query(no_paren_base)
        _add_query(clean_base)
        for pat, expanded in _FRANCHISE_SHORTHAND_RE:
            if pat.search(clean_base):
                if target_edition.lower() != "standard":
                    _add_query(f"{expanded} {target_edition}")
                _add_query(expanded)

        best_candidate: Optional[XboxGameData] = None
        best_score: Optional[tuple[int, int, int, float, int]] = None
        seen_ids: set[str] = set()

        for query_text in queries:
            try:
                candidate_ids = await self._fetch_autosuggest_ids(query_text)
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning(
                    "Xbox autosuggest failed for query={!r}: {}",
                    query_text,
                    exc,
                )
                continue

            new_ids = [pid for pid in candidate_ids if pid not in seen_ids][: self._batch_size]
            if not new_ids:
                continue
            seen_ids.update(new_ids)

            hydrated = await self.fetch_products_by_ids(new_ids)
            for game in hydrated:
                score = _score_xbox_match(clean_base, target_edition, game)
                if score is None:
                    continue
                if best_score is None or score > best_score:
                    best_score = score
                    best_candidate = game

            if best_candidate is not None and best_score is not None and best_score[0] == 1 and best_score[1] == 1:
                break

        return best_candidate


# ------------------------------------------------------------------ #
#  Module-level convenience & CONTRACTS.md §3.2 functions             #
# ------------------------------------------------------------------ #


async def fetch_deals_and_top_games(
    httpx_client: Optional[httpx.AsyncClient] = None,
    *,
    max_items_per_list: int = 200,
    min_delay_s: float = 0.05,
    deals_only: bool = False,
    max_items: int = 60,
) -> list[XboxGameData]:
    """
    Fetch Xbox US Deals & Top Paid giftable games.

    Creates and closes an ``httpx.AsyncClient`` automatically if none is provided.
    """
    if httpx_client is not None:
        client = XboxCatalogClient(
            httpx_client,
            max_items_per_list=max_items_per_list,
            min_delay_s=min_delay_s,
        )
        return await client.fetch_deals_and_top_games(
            deals_only=deals_only, max_items=max_items
        )

    async with httpx.AsyncClient(
        headers={"Accept": "application/json", "User-Agent": "XboxCatalogScanner/1.0"},
        follow_redirects=True,
    ) as managed_client:
        client = XboxCatalogClient(
            managed_client,
            max_items_per_list=max_items_per_list,
            min_delay_s=min_delay_s,
        )
        return await client.fetch_deals_and_top_games(
            deals_only=deals_only, max_items=max_items
        )


async def fetch_xbox_sale_games(
    product_ids: list[str] | None = None,
    *,
    httpx_client: httpx.AsyncClient,
) -> list[XboxGameInfo]:
    """
    CONTRACTS.md §3.2 compatible entrypoint.

    Returns Xbox US games currently on sale (``is_on_sale is True``).
    """
    client = XboxCatalogClient(httpx_client)
    if product_ids is None:
        games = await client.fetch_deals_and_top_games()
    else:
        games = await client.fetch_products_by_ids(product_ids)
    return [g for g in games if g.is_on_sale]


async def fetch_game_sale_end_date(
    product_id: str,
    *,
    httpx_client: httpx.AsyncClient,
) -> Optional[datetime]:
    """
    CONTRACTS.md §3.2 compatible entrypoint.

    Return the UTC datetime when the current sale ends, or None if not on sale.
    """
    client = XboxCatalogClient(httpx_client)
    games = await client.fetch_products_by_ids([product_id])
    if not games or not games[0].is_on_sale:
        return None
    return games[0].sale_end_at


async def search_xbox_product_by_title(
    title: str,
    edition: str | None = None,
    *,
    httpx_client: Optional[httpx.AsyncClient] = None,
) -> Optional[XboxGameData]:
    """
    Search Xbox US Store by listing/game title via Microsoft's public US autosuggest
    endpoint, hydrate candidates via DisplayCatalog, and return the best title + edition match.
    """
    if httpx_client is not None:
        client = XboxCatalogClient(httpx_client)
        return await client.search_xbox_product_by_title(title, edition=edition)

    async with httpx.AsyncClient(
        headers={"Accept": "application/json", "User-Agent": "XboxCatalogScanner/1.0"},
        follow_redirects=True,
        timeout=20.0,
    ) as managed_client:
        client = XboxCatalogClient(managed_client)
        return await client.search_xbox_product_by_title(title, edition=edition)
