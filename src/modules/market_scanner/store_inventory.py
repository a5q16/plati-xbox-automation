"""
src/modules/market_scanner/store_inventory.py
=============================================
Shared live-store inventory index & canonical title/edition matching for
ScannerService, local_scan.py, and WinnerFinderEngine.

Combines:
  1. Owner's active Digiseller storefront products via
     ``POST https://plati.market/xml/seller_goods.asp`` (or authenticated
     ``DigisellerClient.get_seller_goods()``).
  2. DB ``DigisellerListing`` rows (joined with ``XboxGame``).
  3. DB ``SystemSetting('AUTO_SYNC_IGNORED:{pid}')`` rows.
"""

from __future__ import annotations

import inspect
import html
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Any, Optional, Sequence
import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.db.models import DigisellerListing, SystemSetting, XboxGame
from src.modules.market_scanner._editions import (
    extract_edition,
    normalize_title_punctuation,
    strip_edition_markers,
)
from src.modules.market_scanner._http import _purge_non_ascii_cookies
from src.modules.market_scanner.plati_analyzer import (
    _DIGIT_TO_ROMAN,
    _ROMAN_TO_DIGIT,
    _normalize_match_numbers,
)
from src.modules.market_scanner.xbox_catalog import (
    _clean_autosuggest_query,
    normalize_plati_apostrophes,
)

PLATI_SELLER_GOODS_XML_URL = "https://plati.market/xml/seller_goods.asp"
AUTO_SYNC_IGNORE_PREFIX = "AUTO_SYNC_IGNORED:"

_TRAILING_ALIAS_NOISE_RE = re.compile(
    r"(?:\s*[-–—/|:]?\s*(?:gta\s*(?:6|vi|5|v)|rdr\s*2)\s*(?:6|vi|5|v)?)+$",
    re.IGNORECASE,
)
_PRE_CLUSTER_NOISE_PHRASES_RE = re.compile(
    r"(?:"
    r"\bselect\s+(?:an?\s+)?edition\b|\bвыбор\w*\s+издани\w*\b|"
    r"\ball\s+regions?\b|\bregion\s+free\b|\bglobal\b|\bkey\s+in\b|\bkey\s+immediately\b|"
    r"\binstant\b|\bauto\s*delivery\b|\bавтодоставка\b|\bавтовыдача\b|"
    r"\+\s*gift\b|\+\s*подарок\b|\bfor\s+your\s+account\b"
    r")",
    re.IGNORECASE,
)
_PAREN_NUMBER_ONLY_RE = re.compile(r"[\(\[]\s*\d+\s*[\)\]]")
_EMOJI_SYMBOL_RE = re.compile(r"[^\w\s:'\-&.,!?/()\[\]]+", re.UNICODE)
_ALNUM_SPLIT_RE = re.compile(r"([a-z])(\d)", re.IGNORECASE)
_TOKEN_RE = re.compile(r"[a-z0-9]+", re.IGNORECASE)
_STOPWORDS = frozenset({"the", "a", "an", "of", "and", "or", "for", "in", "on", "to", "with"})


def normalize_canonical_cluster_key(
    title: str,
    alt_titles: Sequence[str] = (),
) -> tuple[str, str, str]:
    """
    Normalize a game/listing title into ``(cluster_key, canonical_title, edition)``
    so listings like ``"GTA VI - GTA 6 Ultimate Edition XBOX KEY"`` and
    ``"Grand Theft Auto VI Ultimate Edition"`` map to the exact same key.
    """
    candidates = [t.strip() for t in (*alt_titles, title) if t and t.strip()]
    chosen = (title or "").strip()
    for cand in candidates:
        latin_count = sum(1 for ch in cand if "a" <= ch.lower() <= "z")
        cyr_count = sum(1 for ch in cand if "\u0400" <= ch <= "\u04ff")
        if latin_count >= cyr_count:
            chosen = cand
            break

    edition = extract_edition(chosen)
    if edition == "Standard":
        for cand in candidates:
            ed_alt = extract_edition(cand)
            if ed_alt != "Standard":
                edition = ed_alt
                break

    cleaned = normalize_plati_apostrophes(chosen)
    cleaned = _EMOJI_SYMBOL_RE.sub(" ", cleaned)
    cleaned = _PAREN_NUMBER_ONLY_RE.sub(" ", cleaned)
    cleaned = _PRE_CLUSTER_NOISE_PHRASES_RE.sub(" ", cleaned)
    cleaned = _clean_autosuggest_query(cleaned)
    base = strip_edition_markers(cleaned) or cleaned

    base = re.sub(r"\bgta\s*(?:6|vi)\b", "Grand Theft Auto VI", base, flags=re.IGNORECASE)
    base = re.sub(r"\bgta\s*(?:5|v)\b", "Grand Theft Auto V", base, flags=re.IGNORECASE)
    base = re.sub(r"\brdr\s*2\b", "Red Dead Redemption 2", base, flags=re.IGNORECASE)
    base = re.sub(
        r"\b(grand\s+theft\s+auto\s+(?:vi|6|v|5))\b.*?\b(?:grand\s+theft\s+auto\s+(?:vi|6|v|5)|gta\s*(?:vi|6|v|5))\b.*$",
        r"\1",
        base,
        flags=re.IGNORECASE,
    )
    base = _TRAILING_ALIAS_NOISE_RE.sub("", base).strip(" :-–—|/,&.+")
    if re.search(r"[A-Za-z]{2,}", base):
        base = re.sub(r"[\u0400-\u04FF]+", " ", base)
    base = re.sub(r"\s+", " ", base).strip(" :-–—|/,&.+")
    if not base:
        base = re.sub(r"\s+", " ", chosen).strip()

    norm_cleaned = _ALNUM_SPLIT_RE.sub(
        r"\1 \2", _normalize_match_numbers(normalize_title_punctuation(base)).lower()
    )
    norm_toks = _TOKEN_RE.findall(norm_cleaned)
    key_toks = [
        _ROMAN_TO_DIGIT.get(tok, tok) if tok in _ROMAN_TO_DIGIT else tok
        for tok in norm_toks
        if tok not in _STOPWORDS
    ] or norm_toks
    if not key_toks and base:
        # Cyrillic-only title fallback
        fallback_key = re.sub(r"\s+", " ", base.lower()).strip()
        cluster_key = f"{fallback_key}::{edition.lower()}"
    else:
        cluster_key = f"{' '.join(key_toks)}::{edition.lower()}"
    return cluster_key, base, edition


def canonical_store_key(title: str, edition: Optional[str] = None) -> str:
    """Compute canonical ``base::edition`` key for an Xbox game or Plati product title."""
    clean_title = (title or "").strip()
    if edition and edition.strip() and edition.strip().lower() not in clean_title.lower():
        combined = f"{clean_title} {edition.strip()}".strip()
        key, _, _ = normalize_canonical_cluster_key(combined, (clean_title,))
        return key
    key, _, _ = normalize_canonical_cluster_key(clean_title)
    return key


@dataclass(slots=True)
class StoreOwnedIndex:
    """Combined index of games & Digiseller listings already owned in the seller's store."""

    active_xbox_pids: set[str] = field(default_factory=set)
    owned_digiseller_pids: set[int] = field(default_factory=set)
    ignored_digiseller_pids: set[int] = field(default_factory=set)
    owned_title_keys: set[str] = field(default_factory=set)
    live_store_count: int = 0
    db_listing_count: int = 0

    def is_game_owned(
        self,
        *,
        xbox_product_id: Optional[str] = None,
        title: Optional[str] = None,
        edition: Optional[str] = None,
        competitor_pids: Sequence[int] = (),
    ) -> bool:
        if xbox_product_id and xbox_product_id.strip().upper() in self.active_xbox_pids:
            return True
        if competitor_pids and any(int(pid) in self.owned_digiseller_pids for pid in competitor_pids):
            return True
        if title:
            gkey = canonical_store_key(title, edition)
            if gkey and gkey in self.owned_title_keys:
                return True
        return False


def _parse_store_xml_titles(xml_text: str) -> list[tuple[int, str]]:
    """Extract ALL ``(id_goods, name_goods)`` pairs from ``seller_goods.asp`` XML."""
    if not xml_text or not xml_text.strip().startswith("<"):
        return []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []

    retval = (root.findtext(".//retval") or "").strip()
    if retval not in ("", "0"):
        return []

    out: list[tuple[int, str]] = []
    for row in root.findall(".//rows/row"):
        raw_pid = (row.findtext("id_goods") or "").strip()
        try:
            pid = int(float(raw_pid))
        except (ValueError, TypeError):
            pid = 0
        title = html.unescape((row.findtext("name_goods") or "").strip())
        if pid > 0 and title:
            out.append((pid, title))
    return out


async def _fetch_live_store_via_xml(
    http_client: httpx.AsyncClient,
    seller_id: int,
    *,
    max_pages: int = 5,
    rows_per_page: int = 100,
) -> list[tuple[int, str]]:
    items: list[tuple[int, str]] = []
    seen_pids: set[int] = set()
    for page in range(1, max(1, max_pages) + 1):
        xml_body = (
            "<digiseller.request>"
            f"<id_seller>{int(seller_id)}</id_seller>"
            f"<rows>{rows_per_page}</rows>"
            f"<page>{page}</page>"
            "<currency>USD</currency>"
            "</digiseller.request>"
        )
        try:
            _purge_non_ascii_cookies(http_client)
            resp = await http_client.post(
                PLATI_SELLER_GOODS_XML_URL,
                content=xml_body.encode("utf-8"),
                headers={"Content-Type": "application/xml", "Accept": "application/xml,text/xml"},
                timeout=15.0,
            )
            _purge_non_ascii_cookies(http_client)
            resp.raise_for_status()
        except Exception as exc:
            _purge_non_ascii_cookies(http_client)
            logger.debug(
                "Live store XML seller_goods fetch failed for seller_id={} page={}: {}",
                seller_id,
                page,
                exc,
            )
            break

        page_rows = _parse_store_xml_titles(resp.text)
        if not page_rows:
            break
        added_this_page = 0
        for pid, title in page_rows:
            if pid not in seen_pids:
                seen_pids.add(pid)
                items.append((pid, title))
                added_this_page += 1
        if len(page_rows) < rows_per_page or added_this_page == 0:
            break
    return items


async def _fetch_live_store_via_digiseller_client(
    digiseller_client: Any,
    *,
    max_pages: int = 5,
    rows_per_page: int = 100,
) -> list[tuple[int, str]]:
    get_goods_fn = getattr(digiseller_client, "get_seller_goods", None)
    if not callable(get_goods_fn):
        return []

    items: list[tuple[int, str]] = []
    seen_pids: set[int] = set()
    for page in range(1, max(1, max_pages) + 1):
        try:
            maybe_coro = get_goods_fn(page=page, rows=rows_per_page)
            if not inspect.isawaitable(maybe_coro):
                return []
            page_rows = await maybe_coro
        except TypeError:
            try:
                maybe_coro = get_goods_fn()
                if not inspect.isawaitable(maybe_coro):
                    return []
                page_rows = await maybe_coro
            except Exception as exc:
                logger.debug("get_seller_goods live store fetch failed: {}", exc)
                break
        except Exception as exc:
            logger.debug("get_seller_goods live store fetch failed page={}: {}", page, exc)
            break

        if not isinstance(page_rows, list) or not page_rows:
            break
        added_this_page = 0
        for item in page_rows:
            if not isinstance(item, dict):
                continue
            inactive = False
            for flag in ("is_available", "in_stock", "enabled", "is_active"):
                val = item.get(flag)
                if val in (0, "0", False, "disabled"):
                    inactive = True
                    break
            if inactive:
                continue
            raw_pid = item.get("id_goods") or item.get("id") or item.get("product_id")
            try:
                pid = int(float(str(raw_pid).strip()))
            except (TypeError, ValueError):
                pid = 0
            title = html.unescape(
                str(
                    item.get("name_goods")
                    or item.get("name")
                    or item.get("title")
                    or ""
                ).strip()
            )
            if pid > 0 and title and pid not in seen_pids:
                seen_pids.add(pid)
                items.append((pid, title))
                added_this_page += 1
        if len(page_rows) < rows_per_page or added_this_page == 0:
            break
    return items


async def load_live_store_owned_index(
    session: Optional[AsyncSession],
    *,
    http_client: Optional[httpx.AsyncClient] = None,
    digiseller_client: Optional[Any] = None,
    seller_id: Optional[int] = None,
    allow_mock_http: bool = False,
) -> StoreOwnedIndex:
    """
    Build combined ``StoreOwnedIndex`` from:
      1. Live Digiseller storefront (``get_seller_goods()`` or XML ``seller_goods.asp``)
      2. DB ``DigisellerListing`` rows (+ joined ``XboxGame`` title/edition)
      3. DB ``SystemSetting('AUTO_SYNC_IGNORED:*')`` IDs
    """
    index = StoreOwnedIndex()

    if session is not None:
        listing_rows = (
            await session.execute(
                select(DigisellerListing, XboxGame)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .where(DigisellerListing.is_active.is_(True))
            )
        ).all()
        for listing, game in listing_rows:
            index.db_listing_count += 1
            if listing.xbox_product_id:
                index.active_xbox_pids.add(listing.xbox_product_id.strip().upper())
            if listing.digiseller_product_id > 0:
                index.owned_digiseller_pids.add(int(listing.digiseller_product_id))
            gkey = canonical_store_key(game.title, game.edition)
            if gkey:
                index.owned_title_keys.add(gkey)

        ign_rows = (
            await session.scalars(
                select(SystemSetting).where(
                    SystemSetting.key.like(f"{AUTO_SYNC_IGNORE_PREFIX}%")
                )
            )
        ).all()
        for row in ign_rows:
            raw_id = row.key[len(AUTO_SYNC_IGNORE_PREFIX) :].strip()
            if raw_id.isdigit() and int(raw_id) > 0:
                ign_pid = int(raw_id)
                index.ignored_digiseller_pids.add(ign_pid)
                index.owned_digiseller_pids.add(ign_pid)

    live_items: list[tuple[int, str]] = []
    if digiseller_client is not None:
        live_items = await _fetch_live_store_via_digiseller_client(digiseller_client)

    resolved_sid = int(seller_id if seller_id is not None else (settings.DIGISELLER_SELLER_ID or 0))
    if not live_items and resolved_sid > 0 and http_client is not None:
        is_mock_transport = isinstance(
            getattr(http_client, "_transport", None), httpx.MockTransport
        )
        if not is_mock_transport or allow_mock_http:
            live_items = await _fetch_live_store_via_xml(http_client, resolved_sid)

    for pid, title in live_items:
        index.live_store_count += 1
        index.owned_digiseller_pids.add(pid)
        tkey = canonical_store_key(title)
        if tkey:
            index.owned_title_keys.add(tkey)

    return index
