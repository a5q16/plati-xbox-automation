"""
src/modules/market_scanner/_editions.py
=======================================
Edition extraction and strict edition matching shared between Xbox Store
catalog parsing and Plati.market competitor filtering.
"""

from __future__ import annotations

import re
from typing import Optional

# Ordered table of canonical edition names and regex patterns.
# Adjectives that often occur inside game titles themselves (Gold, Special,
# Complete, Legendary, Anniversary) require an edition/separator context so a
# base game like "Special Forces" is not misclassified.
_EDITION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "Ultimate",
        re.compile(
            r"(?:\bultimate(?:\s+edition)?\b|\bультимейт\b|\bультимативн\w*\s+издани\w*)",
            re.IGNORECASE,
        ),
    ),
    (
        "Deluxe",
        re.compile(
            r"(?:\b(?:digital\s+)?deluxe(?:\s+edition)?\b|\b(?:диджитал\s+)?делюкс\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Premium",
        re.compile(
            r"(?:\bpremium(?:\s+edition)?\b|\bпремиум(?:\s+издани\w*)?)",
            re.IGNORECASE,
        ),
    ),
    (
        "Gold",
        re.compile(
            r"(?:\bgold\s+edition\b|[:\-–—]\s*gold\b|\bголд\s+издани\w*|\bзолот\w*\s+издани\w*|\bgold\s+ed\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "Complete",
        re.compile(
            r"(?:\bcomplete\s+edition\b|[:\-–—]\s*complete\b|\bполн\w*\s+издани\w*)",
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
            r"(?:\banniversary\s+edition\b|\bюбилейн\w*\s+издани\w*)",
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
    r"(?:\bstandard(?:\s+edition)?\b|\bстандарт\w*(?:\s+издани\w*)?|\bбазов\w*\s+издани\w*)",
    re.IGNORECASE,
)

_AMBIGUOUS_MULTI_EDITION_RE = re.compile(
    r"(?:\bselect\s+(?:an?\s+)?(?:edition|version)\b|\ball\s+editions\b|"
    r"выбор\s+издани\w*|выберите\s+издани\w*|все\s+издани\w*)",
    re.IGNORECASE,
)


def extract_all_editions(title: str) -> set[str]:
    """Return all canonical non-standard (plus explicit Standard) editions found in title."""
    found: set[str] = set()
    for canonical, pattern in _EDITION_PATTERNS:
        if pattern.search(title):
            found.add(canonical)
    if _STANDARD_PATTERN.search(title):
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
    """Remove edition words from a title to isolate the base game name."""
    cleaned = title
    for _, pattern in _EDITION_PATTERNS:
        cleaned = pattern.sub(" ", cleaned)
    cleaned = _STANDARD_PATTERN.sub(" ", cleaned)
    cleaned = re.sub(r"\bedition\b|\bиздание\b", " ", cleaned, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", cleaned).strip(" :-–—|/")


def editions_match(expected_edition: Optional[str], listing_title: str) -> bool:
    """
    Verify that a competitor listing matches the target Xbox game's edition.

    Rejects both direct mismatches (Standard vs Ultimate) and ambiguous
    multi-edition listings (e.g. "Standard / Deluxe / Ultimate", "Select an edition")
    whose headline price reflects only the lowest tier.
    """
    if _AMBIGUOUS_MULTI_EDITION_RE.search(listing_title):
        return False

    raw_target = (expected_edition or "Standard").strip() or "Standard"
    if _STANDARD_PATTERN.fullmatch(raw_target):
        target = "Standard"
    else:
        matched = [c for c, pat in _EDITION_PATTERNS if pat.search(raw_target)]
        target = matched[0] if len(matched) == 1 else raw_target
    found = extract_all_editions(listing_title)

    if not found:
        return target.lower() == "standard"

    if len(found) > 1:
        # Multi-edition listing (e.g. "Standard / Ultimate"): ambiguous price
        return False

    only_edition = next(iter(found))
    return only_edition.lower() == target.lower()
