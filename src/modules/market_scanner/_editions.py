"""
src/modules/market_scanner/_editions.py
=======================================
Edition extraction and strict edition matching shared between Xbox Store
catalog parsing and Plati.market competitor filtering.
"""

from __future__ import annotations

import re
from typing import Optional

_PUNCT_TO_SPACE_RE = re.compile(r"[:\-–—|/_]+")

# Ordered table of canonical edition names and regex patterns.
# Primary edition keywords match without requiring the literal word "edition".
_EDITION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "Ultimate",
        re.compile(
            r"(?:\bultimate(?:\s+edition)?\b|\bультимейт(?:\s+издани\w*)?\b|\bультимативн\w*(?:\s+издани\w*)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Deluxe",
        re.compile(
            r"(?:\b(?:digital\s+)?deluxe(?:\s+edition)?\b|\b(?:диджитал\s+)?делюкс\w*(?:\s+издани\w*)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Ultra",
        re.compile(
            r"(?:\bultra(?:\s+edition)?\b|\bультра(?:\s+издани\w*)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Premium",
        re.compile(
            r"(?:\bpremium(?:\s+edition)?\b|\bпремиум(?:\s+издани\w*)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Gold",
        re.compile(
            r"(?:\bgold(?:\s+ed(?:ition)?)?\b|\bголд(?:\s+издани\w*)?\b|\bзолот\w*\s+издани\w*\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Complete",
        re.compile(
            r"(?:\bcomplete(?:\s+edition)?\b|\bполн\w*\s+издани\w*\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Definitive",
        re.compile(
            r"(?:\bdefinitive(?:\s+edition)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Revolution",
        re.compile(
            r"(?:(?<!human\s)(?<!civilization\s)(?<!dance\s)\brevolution(?:\s+edition)?\b|\bреволюци\w*\s+издани\w*\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Galactic",
        re.compile(
            r"(?:\bgalactic(?:\s+edition)?(?!\s+civilizations)\b|\bгалактическ\w*\s+издани\w*\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "GOTY",
        re.compile(
            r"(?:\bgoty\b|\bgame\s+of\s+the\s+year(?:\s+edition)?\b|\bигра\s+года\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Vault",
        re.compile(
            r"(?:\bvault(?:\s+edition)?\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Collector",
        re.compile(
            r"(?:\bcollector'?s?\s+edition\b|\bколлекционн\w*\s+издани\w*)",
            re.IGNORECASE,
        ),
    ),
    (
        "Legendary",
        re.compile(
            r"(?:\blegendary\s+edition\b|\bлегендарн\w*\s+издани\w*)",
            re.IGNORECASE,
        ),
    ),
    (
        "Anniversary",
        re.compile(
            r"(?:\banniversary(?:\s+edition)?\b|\bюбилейн\w*(?:\s+издани\w*)?)",
            re.IGNORECASE,
        ),
    ),
    (
        "Special",
        re.compile(
            r"(?:\bspecial\s+edition\b|\bспециальн\w*\s+издани\w*)",
            re.IGNORECASE,
        ),
    ),
)

_STANDARD_PATTERN = re.compile(
    r"(?:\bstandar[dt](?:\s+edition)?\b|\bстандарт\w*(?:\s+издани\w*)?|\bбазов\w*\s+издани\w*)",
    re.IGNORECASE,
)

_STANDARD_BENIGN_FORMAT_RE = re.compile(
    r"(?:\bdigital\s+version\b|\bcross[\s\-]*gen(?:\s+(?:bundle|edition|version))?\b)",
    re.IGNORECASE,
)

_STANDARD_REJECTED_MARKER_RE = re.compile(
    r"(?:\bbundle\b|\bбандл\b|\bdlc\b|\badd\s+on\b|\bexpansion\b|\bseason\s+pass\b|дополнени\w*)",
    re.IGNORECASE,
)

_DESC_HEADER_EDITION_RE = re.compile(
    r"(?:✅|\bedition\s*[:\-]|\bиздание\s*[:\-]|[\–—\-])",
    re.IGNORECASE,
)

_DESC_EDITION_NEGATION_RE = re.compile(
    r"(?:\bnot\s+|\bno\s+|\bwithout\s+|\bother\s+editions?\b|\bupgrade\b|\bне\s+|\bбез\s+|\bдругие\s+издания\b)",
    re.IGNORECASE,
)

_AMBIGUOUS_MULTI_EDITION_RE = re.compile(
    r"(?:\bselect\s+(?:an?\s+)?(?:edition|version)\b|\ball\s+editions\b|"
    r"выбор\s+издани\w*|выберите\s+издани\w*|все\s+издани\w*)",
    re.IGNORECASE,
)


def normalize_title_punctuation(title: str) -> str:
    """Normalize separator punctuation (':', '-', '|', '/', '_') into spaces."""
    if not title:
        return ""
    cleaned = _PUNCT_TO_SPACE_RE.sub(" ", title)
    return re.sub(r"\s+", " ", cleaned).strip()


def extract_all_editions(title: str) -> set[str]:
    """Return all canonical non-standard (plus explicit Standard) editions found in title."""
    normalized = normalize_title_punctuation(title)
    found: set[str] = set()
    for canonical, pattern in _EDITION_PATTERNS:
        if pattern.search(normalized):
            found.add(canonical)
    if _STANDARD_PATTERN.search(normalized):
        found.add("Standard")
    return found


def extract_edition(title: str) -> str:
    """
    Extract canonical edition label from a store or listing title.

    Defaults to ``"Standard"`` when no special edition marker is detected.
    """
    found = extract_all_editions(title)
    non_standard = found - {"Standard"}
    if not non_standard:
        return "Standard"
    # Return the first deterministic match per table order
    for canonical, _ in _EDITION_PATTERNS:
        if canonical in non_standard:
            return canonical
    return "Standard"


def strip_edition_markers(title: str) -> str:
    """Remove edition words, format noise, and dangling trailing connectors from a title."""
    cleaned = normalize_title_punctuation(title)
    # Strip "The <Edition>" safely before edition regexes run so "The" does not dangle
    cleaned = re.sub(
        r"(?<=\S)\s+\bthe\s+(?=(?:ultimate|deluxe|ultra|premium|gold|complete|"
        r"definitive|revolution|galactic|vault|collector'?s?|legendary|anniversary|special|standard|standart)\b)",
        " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = _STANDARD_BENIGN_FORMAT_RE.sub(" ", cleaned)
    for _, pattern in _EDITION_PATTERNS:
        cleaned = pattern.sub(" ", cleaned)
    cleaned = _STANDARD_PATTERN.sub(" ", cleaned)
    cleaned = re.sub(r"\bedition\b|\bиздание\b", " ", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    # Strip dangling trailing connectors left after removing suffix editions/formats
    cleaned = re.sub(r"(?:\s+(?:the|and|with|for))*[\s&:\-–—|/,.]*$", "", cleaned, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", cleaned).strip()


def editions_match(
    expected_edition: Optional[str],
    listing_title: str,
    *,
    allow_bundle: bool = False,
) -> bool:
    """
    Verify that a competitor listing matches the target Xbox game's edition.

    Rejects both direct mismatches (Standard vs Ultimate) and ambiguous
    multi-edition listings (e.g. "Standard / Deluxe / Ultimate", "Select an edition")
    whose headline price reflects only the lowest tier. Standard edition also
    strictly rejects bundle and DLC listings (while permitting Digital Version / Cross-Gen,
    and permitting ``bundle`` only when ``allow_bundle=True`` for collection/bundle titles).
    """
    normalized_listing = normalize_title_punctuation(listing_title)
    if _AMBIGUOUS_MULTI_EDITION_RE.search(normalized_listing):
        return False

    raw_target = normalize_title_punctuation((expected_edition or "Standard").strip()) or "Standard"
    if _STANDARD_PATTERN.fullmatch(raw_target):
        target = "Standard"
    else:
        matched = [c for c, pat in _EDITION_PATTERNS if pat.search(raw_target)]
        target = matched[0] if len(matched) == 1 else raw_target

    listing_for_bundle_check = _STANDARD_BENIGN_FORMAT_RE.sub(" ", normalized_listing)
    if allow_bundle:
        listing_for_bundle_check = re.sub(
            r"\b(?:bundle|бандл)\b", " ", listing_for_bundle_check, flags=re.IGNORECASE
        )
    if target.lower() == "standard" and _STANDARD_REJECTED_MARKER_RE.search(listing_for_bundle_check):
        return False

    found = extract_all_editions(normalized_listing)

    if not found:
        return target.lower() == "standard"

    if len(found) > 1:
        # Multi-edition listing (e.g. "Standard / Ultimate"): ambiguous price
        return False

    only_edition = next(iter(found))
    return only_edition.lower() == target.lower()


def detect_description_edition_conflict(
    expected_edition: Optional[str],
    listing_title: str,
    listing_description: str,
) -> Optional[str]:
    """
    Detect when a seller's headline title omits a special edition (or uses
    ``"Remastered"`` for a ``"Standard"`` target) while the opening header of
    ``listing_description`` explicitly specifies a different edition (e.g.
    ``5697709`` declaring ``"✅ The Witcher 3: Wild Hunt – Complete Edition"``).

    Returns the conflicting canonical edition name, or ``None`` if consistent.
    """
    if not listing_description:
        return None

    target = extract_edition(expected_edition or "Standard")
    if target.lower() != "standard":
        return None

    title_editions = extract_all_editions(listing_title)
    if title_editions - {"Standard"}:
        return None

    head = listing_description[:420]
    for raw_seg in re.split(r"[\r\n]+|(?=[✅🔑🛒🎮])", head):
        seg = raw_seg.strip()
        if not seg or _DESC_EDITION_NEGATION_RE.search(seg):
            continue
        if not _DESC_HEADER_EDITION_RE.search(seg):
            continue
        found = extract_all_editions(seg) - {"Standard"}
        if found:
            return next(iter(found))
    return None
