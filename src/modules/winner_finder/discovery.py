"""
src/modules/winner_finder/discovery.py
======================================
Plati-First Discovery & Seed + Auto-Discover Competitor Spy.

Uses ONLY verified HTTP 200 endpoints from Phase 1 `--probe-plati-api` alongside
existing Option C helpers in ``PlatiAnalyzer`` and ``XboxCatalogClient``:
  - Source A: Popularity-sorted Xbox catalog via
    ``GET https://api.digiseller.com/api/cataloguer/front/products``
    (``ownerId=plati``, ``categoryId=33177``, ``attributes[]=37799-80935``,
    ``sortBy=popular``, ``currency=USD``).
  - Source B: Seed + Auto-Discover Seller Spy via
    ``POST https://plati.market/xml/seller_goods.asp`` across
    ``settings.WINNER_SEED_SELLERS`` plus newly discovered high-volume or
    lowest-priced Xbox Code sellers.
  - Source C: Canonical ``(base_game_title, edition)`` clustering, Xbox US Store
    matching via ``XboxCatalogClient.search_xbox_product_by_title`` + batch
    ``DisplayCatalog v7.0`` lookup, and Option C competitor collection reusing
    ``PlatiAnalyzer`` (``suggest.ashx`` + ``/games/product/{id_cb}`` +
    ``block_goods_category_2.asp`` + ``list2`` + paced ``/data``).
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import html
import inspect
import re
from typing import Any, Callable, Optional, Sequence
import xml.etree.ElementTree as ET

import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.schemas import XboxGameData
from src.db.models import CompetitorPriceHistory
from src.modules.market_scanner._editions import (
    editions_match,
    extract_all_editions,
    extract_edition,
    normalize_title_punctuation,
    strip_edition_markers,
)
from src.modules.market_scanner._http import RateLimitedHttpClient, _purge_non_ascii_cookies
from src.modules.market_scanner.plati_analyzer import (
    PLATI_CATALOGUER_PRODUCTS_URL,
    XBOX_PLATFORM_ATTRIBUTE,
    PlatiAnalyzer,
    _COLLECTION_OR_BUNDLE_RE,
    _DLC_OR_SUB_RE,
    _NEGATED_PLATFORM_RE,
    _OTHER_PLATFORM_TITLE_RE,
    _XBOX_PLATFORM_RE,
    _extract_price_usd,
    _strip_html,
    _to_decimal_2dp,
    _to_int,
    parse_product_data_payload,
)
from src.modules.market_scanner.store_inventory import (
    _ALNUM_SPLIT_RE,
    _DIGIT_TO_ROMAN,
    _EMOJI_SYMBOL_RE,
    _PAREN_NUMBER_ONLY_RE,
    _PRE_CLUSTER_NOISE_PHRASES_RE,
    _ROMAN_TO_DIGIT,
    _STOPWORDS,
    _TOKEN_RE,
    _TRAILING_ALIAS_NOISE_RE,
    canonical_store_key,
    normalize_canonical_cluster_key,
    _normalize_match_numbers,
)
from src.modules.market_scanner.xbox_catalog import (
    XboxCatalogClient,
    _clean_autosuggest_query,
)
from src.modules.winner_finder.schemas import (
    DiscoveredCandidateCluster,
    DiscoveryStats,
    PlatiRawListing,
)

PLATI_GAMES_CATEGORY_ID = 33177
PLATI_SELLER_GOODS_XML_URL = "https://plati.market/xml/seller_goods.asp"

# Verified Digiseller seller IDs for default WINNER_SEED_SELLERS (used as fallback
# only when dynamic discovery from Source A / DB / Source C hasn't seen the seller).
KNOWN_SEED_SELLER_IDS: dict[str, int] = {
    "nemeni": 322612,
    "lmao_94": 278387,
    "freshkeys": 1078006,
    "gamesfor_xbox": 998188,
    "ossis": 339010,
    "xboxigri": 804316,
    "gamessales": 479276,
    "gamingparadise": 1202090,
}

_NON_GAME_NOISE_RE = re.compile(
    r"(?:"
    r"\bgame\s*pass\b|\bea\s*play\b|\bubisoft\+|"
    r"\bgift\s*card\b|\bподарочн\w*\s+карт\w*|\bпополнени\w*\b|\btop[\s\-]*up\b|"
    r"\btrading\s*bot\b|\btrade\s*bot\b|\bautobuyer\b|\bsnipe\w*\s*bot\b|"
    r"услуг\w*\s+(?:авто)?активац\w*|помощь\s+с\s+активац\w*|"
    r"\b(?:activation|boosting|purchase|trade|trading|key\s+activation)\s+service\b|"
    r"\b(?:fc|fifa)\s*points\b|\bvbucks\b|\bv-?bucks\b|\bshark\s*(?:cash\s*)?card\b|"
    r"\b\d+\s*(?:points|coins|tokens?|credits|gems?)\b|монет\w*|валют\w*"
    r")",
    re.IGNORECASE,
)

_STOPWORDS_COMPAT = _STOPWORDS


def _expand_query_tokens(text: str) -> set[str]:
    """Tokenize text while splitting merged alphanumerics like ``fc27`` -> ``fc``, ``27``."""
    cleaned = _ALNUM_SPLIT_RE.sub(r"\1 \2", _normalize_match_numbers(text).lower())
    raw_tokens = _TOKEN_RE.findall(cleaned)
    tokens: set[str] = set()
    for tok in raw_tokens:
        if tok in _STOPWORDS_COMPAT:
            continue
        tokens.add(tok)
        if tok in _ROMAN_TO_DIGIT:
            tokens.add(_ROMAN_TO_DIGIT[tok])
        elif tok in _DIGIT_TO_ROMAN:
            tokens.add(_DIGIT_TO_ROMAN[tok])
    if "gta" in tokens:
        tokens.update({"grand", "theft", "auto"})
    if "rdr" in tokens:
        tokens.update({"red", "dead", "redemption"})
    return tokens


def _shares_game_tokens(xbox_title: str, candidate_title: str) -> bool:
    """
    Loose same-game gate keeping accounts, bots, activations, and DLCs for the target
    game in play for 4-layer classification while filtering completely unrelated games.
    """
    from src.modules.market_scanner._editions import strip_edition_markers

    target_base = strip_edition_markers(_clean_autosuggest_query(xbox_title)) or xbox_title
    target_toks = _expand_query_tokens(target_base)
    if not target_toks:
        return False
    cand_toks = _expand_query_tokens(candidate_title)
    if not cand_toks:
        return False
    overlap = target_toks & cand_toks
    if not overlap:
        return False
    if len(target_toks) == 1:
        return bool(overlap)
    # Require >= 50% of meaningful base tokens (or >= 2 tokens) to overlap
    return len(overlap) >= max(1, (len(target_toks) + 1) // 2)


_MULTI_GAME_ACCOUNT_SPAM_RE = re.compile(
    r"(?:\+\s*\d{2,}\s*(?:games|игр)\b|\bpc\s+windows\b)",
    re.IGNORECASE,
)


def _is_precluster_xbox_game_candidate(title: str, alt_titles: Sequence[str] = ()) -> bool:
    """
    Keep Xbox-relevant game listings for clustering while dropping obvious Steam-only,
    PSN-only, subscription (Game Pass), currency pack, or standalone service ads.
    """
    titles = [t for t in (title, *alt_titles) if t and t.strip()]
    if not titles:
        return False

    has_xbox = any(_XBOX_PLATFORM_RE.search(t) for t in titles)
    for t in titles:
        stripped_neg = _NEGATED_PLATFORM_RE.sub(" ", t)
        if _OTHER_PLATFORM_TITLE_RE.search(stripped_neg) and not has_xbox:
            return False
        if _MULTI_GAME_ACCOUNT_SPAM_RE.search(t) and not has_xbox:
            return False
        if _NON_GAME_NOISE_RE.search(t):
            return False
        if _DLC_OR_SUB_RE.search(t):
            return False
    return True


def _parse_cataloguer_popular_items(
    payload: Any,
    *,
    source_tag: str = "cataloguer_popular",
) -> list[PlatiRawListing]:
    """Parse ``api.digiseller.com/api/cataloguer/front/products`` JSON items."""
    if not isinstance(payload, dict):
        return []
    content = payload.get("content")
    if not isinstance(content, dict):
        return []
    items = content.get("items") or content.get("products") or []
    if not isinstance(items, list):
        return []

    parsed: list[PlatiRawListing] = []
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

        title = name_en or name_ru
        if not title:
            continue
        alt_titles = [t for t in (name_en, name_ru) if t and t != title]

        currency = str(item.get("currency") or "USD").upper()
        price_usd = _to_decimal_2dp(item.get("price")) if currency == "USD" else None
        if price_usd is None or price_usd <= Decimal("0.00"):
            price_usd = _extract_price_usd(item)
        if price_usd is None or price_usd <= Decimal("0.00"):
            continue

        sales_hidden = bool(item.get("hide_total_sales"))
        total_sales = 0 if sales_hidden else max(0, _to_int(item.get("total_sales"), default=0))
        month_sales = max(0, _to_int(item.get("month_sales"), default=0))
        seller_id = _to_int(item.get("seller_id") or item.get("id_seller"), default=0) or None
        seller_name = str(item.get("seller_name") or "").strip()
        section_id = _to_int(item.get("owner_section_id") or item.get("section_id"), default=0) or None

        parsed.append(
            PlatiRawListing(
                product_id=pid,
                title=title,
                alt_titles=alt_titles,
                price_usd=price_usd,
                seller_id=seller_id,
                seller_name=seller_name,
                sales_count=total_sales,
                sales_hidden=sales_hidden,
                month_sales=month_sales,
                in_stock=True,
                section_id=section_id,
                from_xbox_code_facet=False,
                sources=[source_tag],
            )
        )
    return parsed


def _parse_seller_goods_xml(xml_text: str) -> tuple[Optional[int], str, list[PlatiRawListing]]:
    """Parse ``POST https://plati.market/xml/seller_goods.asp`` XML response."""
    if not xml_text or not xml_text.strip().startswith("<"):
        return None, "", []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return None, "", []

    retval = (root.findtext(".//retval") or "").strip()
    if retval not in ("", "0"):
        return None, "", []

    seller_id = _to_int(root.findtext(".//id_seller"), default=0) or None
    seller_name = (root.findtext(".//name_seller") or "").strip()

    items: list[PlatiRawListing] = []
    for row in root.findall(".//rows/row"):
        pid = _to_int(row.findtext("id_goods"), default=0)
        if pid <= 0:
            continue
        title = html.unescape((row.findtext("name_goods") or "").strip())
        if not title:
            continue

        currency = (row.findtext("currency") or "").strip().upper()
        raw_price = (row.findtext("price") or "").strip()
        usd_sale_price = (row.findtext("./sale_info/common_price_usd") or "").strip()
        if usd_sale_price:
            price_usd = _to_decimal_2dp(usd_sale_price)
        elif currency in ("", "USD"):
            price_usd = _to_decimal_2dp(raw_price)
        else:
            price_usd = None

        if price_usd is None or price_usd <= Decimal("0.00"):
            continue

        sales_hidden = (row.findtext("cnt_sell_hidden") or "0").strip() in ("1", "true", "True")
        sales_count = 0 if sales_hidden else max(0, _to_int(row.findtext("cnt_sell"), default=0))
        good_resp_hidden = (row.findtext("cnt_goodresponses_hidden") or "0").strip() in (
            "1",
            "true",
            "True",
        )
        pos_reviews = (
            0
            if good_resp_hidden
            else max(0, _to_int(row.findtext("cnt_goodresponses"), default=0))
        )

        items.append(
            PlatiRawListing(
                product_id=pid,
                title=title,
                price_usd=price_usd,
                seller_id=seller_id,
                seller_name=seller_name,
                sales_count=sales_count,
                sales_hidden=sales_hidden,
                positive_reviews=pos_reviews,
                in_stock=True,
                from_xbox_code_facet=False,
                sources=["seller_spy"],
            )
        )
    return seller_id, seller_name, items


def _merge_raw_listing(existing: PlatiRawListing, incoming: PlatiRawListing) -> PlatiRawListing:
    """Merge duplicate product listings across discovery sources without losing metadata."""
    alts = list(dict.fromkeys([*existing.alt_titles, *incoming.alt_titles]))
    if incoming.title != existing.title and incoming.title not in alts:
        alts.append(incoming.title)
    sources = list(dict.fromkeys([*existing.sources, *incoming.sources]))

    return existing.model_copy(
        update={
            "alt_titles": alts,
            "price_usd": min(existing.price_usd, incoming.price_usd),
            "seller_id": existing.seller_id or incoming.seller_id,
            "seller_name": existing.seller_name or incoming.seller_name,
            "sales_count": max(existing.sales_count, incoming.sales_count),
            "sales_hidden": existing.sales_hidden or incoming.sales_hidden,
            "month_sales": max(existing.month_sales, incoming.month_sales),
            "positive_reviews": max(existing.positive_reviews, incoming.positive_reviews),
            "in_stock": existing.in_stock and incoming.in_stock,
            "category_id": existing.category_id or incoming.category_id,
            "section_id": existing.section_id or incoming.section_id,
            "category_facet_id": existing.category_facet_id or incoming.category_facet_id,
            "facet_label": existing.facet_label or incoming.facet_label,
            "id_cb": existing.id_cb or incoming.id_cb,
            "from_xbox_code_facet": existing.from_xbox_code_facet or incoming.from_xbox_code_facet,
            "description": existing.description or incoming.description,
            "options": existing.options if existing.options is not None else incoming.options,
            "options_text": existing.options_text or incoming.options_text,
            "sources": sources,
        }
    )


_PRE_REJECT_TRAPS_RE = re.compile(
    r"(?:"
    r"аккаунт\w*|\bакк\b|\baccounts?\b|аренда|\brent(?:al)?\b|\boffline\b|офф?лайн|"
    r"\bp[123]\b|\bп[123]\b|с\s+заходом|screen\s*time|\bshared\b|"
    r"trading\s*bot|\btrader\b|\bboost(?:ing)?\b|\bdlc\b|add-?on|season\s*pass|"
    r"\b\d+\s*(?:points|coins|tokens?)\b|\b(?:fc|fifa|cod|apex)\s*(?:points|coins)\b|\bv-?bucks\b"
    r")",
    re.IGNORECASE,
)


def _looks_obviously_rejected_in_prescreen(
    title: str,
    description: str,
    *,
    xbox_title: str,
    target_edition: str,
) -> bool:
    """
    Identify candidates already deterministically invalid from title + ``list2`` info
    (e.g. rentals, accounts, bots, competing Steam/PSN platforms, wrong editions) so
    they are still audited by the 4-layer classifier WITHOUT wasting ``/data`` fetches.
    """
    t_norm = title.strip()
    if not t_norm:
        return True
    if _PRE_REJECT_TRAPS_RE.search(t_norm):
        return True
    stripped_neg = _NEGATED_PLATFORM_RE.sub(" ", t_norm)
    if _OTHER_PLATFORM_TITLE_RE.search(stripped_neg):
        return True
    allow_bundle = bool(_COLLECTION_OR_BUNDLE_RE.search(normalize_title_punctuation(xbox_title)))
    if not editions_match(target_edition, t_norm, allow_bundle=allow_bundle):
        return True
    if description and _PRE_REJECT_TRAPS_RE.search(_strip_html(description)[:400]):
        # Only fast-skip on description if it explicitly declares rental/account/dlc
        if re.search(
            r"\b(?:rent|rental|product\s+type\s*[:\-]\s*(?:add-?on|service)|shared\s+account|login\s+and\s+password)\b|"
            r"аренда|логин\s+и\s+пароль|общий\s+аккаунт|данные\s+от\s+аккаунт",
            _strip_html(description)[:500],
            re.IGNORECASE,
        ):
            return True
    return False


def _emit_progress(
    progress_cb: Optional[Callable[[str], None]],
    message: str,
) -> None:
    """Invoke optional progress callback safely without ever interrupting discovery."""
    if progress_cb is None:
        return
    try:
        progress_cb(message)
    except Exception as exc:
        logger.debug("Discovery progress_cb error: {}", exc)


class PlatiFirstDiscovery:
    """
    Coordinates Plati-First discovery (Source A popular cataloguer + Source B seed &
    auto-discovered seller spy + Source C Xbox US Store matching and Option C
    competitor collection).
    """

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        xbox_catalog: Optional[XboxCatalogClient] = None,
        plati_analyzer: Optional[PlatiAnalyzer] = None,
        popular_pages: Optional[int] = None,
        popular_page_size: int = 100,
        seller_rows: int = 100,
        seller_pages: Optional[int] = None,
        max_auto_sellers: Optional[int] = None,
        max_total_sellers: Optional[int] = None,
        max_detail_fetches: int = 12,
        prehydrate_limit: int = 40,
        min_delay_s: float = 0.2,
    ) -> None:
        self._raw_http = httpx_client
        self._http = RateLimitedHttpClient(
            httpx_client,
            max_concurrency=3,
            min_delay_s=min_delay_s,
            max_retries=2,
            base_backoff_s=0.5,
            timeout_s=15.0,
        )
        self._xbox = xbox_catalog or XboxCatalogClient(
            httpx_client,
            max_concurrency=6,
            min_delay_s=0.05,
            max_retries=2,
            timeout_s=15.0,
        )
        self._analyzer = plati_analyzer or PlatiAnalyzer(
            httpx_client,
            search_rows=80,
            max_detail_fetches=max_detail_fetches,
            early_exit_target=8,
            prehydrate_limit=prehydrate_limit,
            top_n=8,
            max_concurrency=3,
            min_delay_s=min_delay_s,
            max_retries=2,
            timeout_s=15.0,
        )
        cfg_pages = max(1, int(settings.WINNER_CATALOGUER_PAGES))
        cfg_seller_limit = max(1, int(settings.WINNER_SELLER_SPY_LIMIT))
        cfg_rows_limit = max(10, int(settings.WINNER_SELLER_ROWS_LIMIT))

        self._popular_pages = max(1, popular_pages if popular_pages is not None else cfg_pages)
        self._popular_page_size = max(10, min(popular_page_size, 100))
        self._seller_rows = max(10, min(seller_rows, 100))
        self._seller_pages = max(
            1,
            seller_pages
            if seller_pages is not None
            else (cfg_rows_limit + self._seller_rows - 1) // self._seller_rows,
        )
        self._max_total_sellers = max(
            1,
            max_total_sellers if max_total_sellers is not None else cfg_seller_limit,
        )
        self._max_auto_sellers = max(
            0,
            max_auto_sellers
            if max_auto_sellers is not None
            else max(7, self._max_total_sellers - 8),
        )
        self._max_detail_fetches = max(1, max_detail_fetches)
        self._prehydrate_limit = max(1, prehydrate_limit)

    async def _fetch_cataloguer_sort(
        self,
        *,
        sort_by: str,
        max_pages: int,
        source_tag: str,
        collected: dict[int, PlatiRawListing],
    ) -> None:
        for page in range(1, max(1, max_pages) + 1):
            params: list[tuple[str, Any]] = [
                ("ownerId", "plati"),
                ("categoryId", str(PLATI_GAMES_CATEGORY_ID)),
                ("getProductsRecursive", "true"),
                ("attributes[]", XBOX_PLATFORM_ATTRIBUTE),
                ("sortBy", sort_by),
                ("currency", "USD"),
                ("page", str(page)),
                ("count", str(self._popular_page_size)),
                ("lang", "en-US"),
            ]
            try:
                resp = await self._http.get(
                    PLATI_CATALOGUER_PRODUCTS_URL,
                    params=params,
                    headers={"Accept": "application/json"},
                )
                items = _parse_cataloguer_popular_items(
                    resp.json(), source_tag=source_tag
                )
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning(
                    "Source A cataloguer ({}) page {} failed: {}", sort_by, page, exc
                )
                break

            if not items:
                break
            for item in items:
                prev = collected.get(item.product_id)
                collected[item.product_id] = (
                    _merge_raw_listing(prev, item) if prev is not None else item
                )
            if len(items) < self._popular_page_size:
                break

    async def fetch_popular_xbox_catalog(self) -> list[PlatiRawListing]:
        """
        Source A: Query Plati Xbox catalog across up to 10 pages total
        (``sortBy=popular`` 1–5, ``sortBy=sales`` 1–3, ``sortBy=new`` 1–2) via
        ``GET https://api.digiseller.com/api/cataloguer/front/products``.
        """
        collected: dict[int, PlatiRawListing] = {}
        pop_pages = max(1, min(5, self._popular_pages))
        await self._fetch_cataloguer_sort(
            sort_by="popular",
            max_pages=pop_pages,
            source_tag="cataloguer_popular",
            collected=collected,
        )
        if self._popular_pages >= 3:
            sales_pages = min(3, max(1, (self._popular_pages - pop_pages + 1) // 2 + 1))
            await self._fetch_cataloguer_sort(
                sort_by="sales",
                max_pages=sales_pages,
                source_tag="cataloguer_sales",
                collected=collected,
            )
            new_pages = min(2, max(1, self._popular_pages - pop_pages - sales_pages))
        else:
            new_pages = min(2, self._popular_pages)
        await self._fetch_cataloguer_sort(
            sort_by="new",
            max_pages=new_pages,
            source_tag="cataloguer_new",
            collected=collected,
        )
        return list(collected.values())

    async def fetch_seller_goods(
        self,
        seller_id: int,
        *,
        source_tag: str = "seed_seller",
    ) -> tuple[Optional[int], str, list[PlatiRawListing]]:
        """
        Source B helper: Fetch up to ``self._seller_pages * self._seller_rows`` (default 200)
        products from a seller via ``POST https://plati.market/xml/seller_goods.asp``.
        """
        parsed_sid: Optional[int] = None
        parsed_name = ""
        all_rows: dict[int, PlatiRawListing] = {}

        for page in range(1, self._seller_pages + 1):
            xml_body = (
                "<digiseller.request>"
                f"<id_seller>{int(seller_id)}</id_seller>"
                f"<rows>{self._seller_rows}</rows>"
                f"<page>{page}</page>"
                "<currency>USD</currency>"
                "</digiseller.request>"
            )
            try:
                resp = await self._post_xml(PLATI_SELLER_GOODS_XML_URL, xml_body)
            except httpx.HTTPError as exc:
                logger.warning(
                    "Seller goods XML fetch failed for seller_id={} page={}: {}",
                    seller_id,
                    page,
                    exc,
                )
                break

            pg_sid, pg_name, rows = _parse_seller_goods_xml(resp.text)
            if parsed_sid is None and pg_sid is not None:
                parsed_sid = pg_sid
            if not parsed_name and pg_name:
                parsed_name = pg_name
            if not rows:
                break

            new_on_page = 0
            for row in rows:
                tagged_row = row.model_copy(update={"sources": [source_tag]})
                if row.product_id not in all_rows:
                    all_rows[row.product_id] = tagged_row
                    new_on_page += 1
            if len(rows) < self._seller_rows or new_on_page == 0:
                break

        return parsed_sid, parsed_name, list(all_rows.values())

    async def _post_xml(self, url: str, xml_body: str) -> httpx.Response:
        async with self._http._semaphore:  # noqa: SLF001
            await self._http._throttle()  # noqa: SLF001
            _purge_non_ascii_cookies(self._raw_http)
            try:
                resp = await self._raw_http.post(
                    url,
                    content=xml_body.encode("utf-8"),
                    headers={"Content-Type": "application/xml", "Accept": "application/xml,text/xml"},
                    timeout=15.0,
                )
            finally:
                _purge_non_ascii_cookies(self._raw_http)
            resp.raise_for_status()
            return resp

    async def _load_known_sellers_from_db(
        self,
        session: Optional[AsyncSession],
    ) -> dict[str, int]:
        if session is None:
            return {}
        try:
            rows = (
                await session.execute(
                    select(
                        CompetitorPriceHistory.seller_name,
                        CompetitorPriceHistory.seller_id,
                    )
                    .where(
                        CompetitorPriceHistory.seller_id.is_not(None),
                        CompetitorPriceHistory.seller_name != "",
                    )
                    .limit(500)
                )
            ).all()
        except Exception:
            return {}
        mapping: dict[str, int] = {}
        for name, sid in rows:
            clean = str(name or "").strip().lower()
            if clean and isinstance(sid, int) and sid > 0:
                mapping[clean] = sid
        return mapping

    async def resolve_seed_seller_ids(
        self,
        *,
        popular_listings: Sequence[PlatiRawListing],
        session: Optional[AsyncSession] = None,
        seed_sellers: Optional[Sequence[str]] = None,
    ) -> dict[str, int]:
        """Resolve configured seed seller names/IDs to Digiseller ``seller_id`` ints."""
        seeds = list(seed_sellers) if seed_sellers is not None else settings.winner_seed_sellers_list
        dynamic_map = await self._load_known_sellers_from_db(session)
        for item in popular_listings:
            if item.seller_name and item.seller_id:
                dynamic_map[item.seller_name.strip().lower()] = int(item.seller_id)

        resolved: dict[str, int] = {}
        for entry in seeds:
            clean = entry.strip()
            if not clean:
                continue
            if clean.isdigit():
                resolved[clean] = int(clean)
                continue
            low = clean.lower()
            if low in dynamic_map:
                resolved[clean] = dynamic_map[low]
            elif low in KNOWN_SEED_SELLER_IDS:
                resolved[clean] = KNOWN_SEED_SELLER_IDS[low]
        return resolved

    def _build_clusters_from_listings(
        self,
        listings: Sequence[PlatiRawListing],
        *,
        seed_seller_ids: set[int],
        stats: DiscoveryStats,
    ) -> dict[str, DiscoveredCandidateCluster]:
        clusters: dict[str, DiscoveredCandidateCluster] = {}
        for item in listings:
            if not _is_precluster_xbox_game_candidate(item.title, item.alt_titles):
                stats.noise_filtered_pre_cluster += 1
                continue
            cluster_key, canonical_title, edition = normalize_canonical_cluster_key(
                item.title, item.alt_titles
            )
            seed_bonus = 40 if (item.seller_id and item.seller_id in seed_seller_ids) else 0
            item_pop = item.month_sales * 3 + min(max(0, item.sales_count), 500) + seed_bonus

            existing = clusters.get(cluster_key)
            if existing is None:
                clusters[cluster_key] = DiscoveredCandidateCluster(
                    cluster_key=cluster_key,
                    canonical_title=canonical_title,
                    edition=edition,
                    seed_listings=[item],
                    cataloguer_q=canonical_title,
                    discovered_via=list(item.sources),
                    popularity_signal=item_pop + 20,
                )
            else:
                existing.seed_listings.append(item)
                for src in item.sources:
                    if src not in existing.discovered_via:
                        existing.discovered_via.append(src)
                existing.popularity_signal += item_pop + 20
        return clusters

    async def _collect_option_c_competitors(
        self,
        xbox_game: XboxGameData,
        *,
        cluster_seed_listings: Sequence[PlatiRawListing],
    ) -> tuple[dict[str, Any], list[PlatiRawListing]]:
        """
        Collect competing Xbox Code listings for ``xbox_game`` using existing
        Option C helpers in ``PlatiAnalyzer`` (``suggest.ashx``, ``/games/product/{id_cb}``,
        ``block_goods_category_2.asp``, ``cataloguer``, ``list2``, and paced ``/data``)
        WITHOUT hiding rejected accounts/bots/anomalies so Layer 1-4 classifier can audit them.
        """
        target_edition = xbox_game.edition or extract_edition(xbox_game.title)
        id_cb, id_cs, query_base, hybrid_raw = await self._analyzer._discover_hybrid_candidates(  # noqa: SLF001
            xbox_game.title,
            target_edition=target_edition,
            match_edition=True,
            category_id=None,
        )

        # Merge hybrid candidates with cluster listings from Source A / Source B
        by_pid: dict[int, dict[str, Any]] = {}
        for src in hybrid_raw:
            pid = _to_int(src.get("id"), default=0)
            if pid <= 0:
                continue
            by_pid[pid] = dict(src)

        for seed_item in cluster_seed_listings:
            pid = seed_item.product_id
            if pid not in by_pid:
                by_pid[pid] = {
                    "id": pid,
                    "name": seed_item.title,
                    "_alt_titles": [seed_item.title, *seed_item.alt_titles],
                    "price_usd": str(seed_item.price_usd),
                    "id_seller": seed_item.seller_id,
                    "seller_name": seed_item.seller_name,
                    "cnt_sell": -1 if seed_item.sales_hidden else seed_item.sales_count,
                    "month_sales": seed_item.month_sales,
                    "is_available": 1 if seed_item.in_stock else 0,
                    "from_xbox_code_facet": seed_item.from_xbox_code_facet,
                    "facet_id_c": seed_item.category_facet_id,
                    "facet_id_cb": seed_item.id_cb,
                    "_sources": list(seed_item.sources),
                }
            else:
                entry = by_pid[pid]
                entry.setdefault("_sources", [])
                for s in seed_item.sources:
                    if s not in entry["_sources"]:
                        entry["_sources"].append(s)
                if not entry.get("id_seller") and seed_item.seller_id:
                    entry["id_seller"] = seed_item.seller_id
                if not entry.get("seller_name") and seed_item.seller_name:
                    entry["seller_name"] = seed_item.seller_name

        # Harvest related Deluxe/Gold/Ultimate editions surfaced on Plati for this game
        surfaced_editions: set[str] = set()
        _expansion_editions = {"Deluxe", "Gold", "Ultimate"}

        # Partition into non-trap facet items, non-trap search items, and up to 8 cheap traps
        # BEFORE slicing `top_pre` so >40 cheap rentals/accounts never evict real Xbox Code keys!
        facet_survivors: list[tuple[Decimal, int, dict[str, Any]]] = []
        other_survivors: list[tuple[Decimal, int, dict[str, Any]]] = []
        trap_candidates: list[tuple[Decimal, int, dict[str, Any]]] = []

        for pid, item in by_pid.items():
            titles = [
                html.unescape(str(t)).strip()
                for t in [
                    item.get("name_eng"),
                    item.get("name"),
                    item.get("title"),
                    *(item.get("_alt_titles") or []),
                ]
                if t and str(t).strip()
            ]
            if target_edition == "Standard":
                for t in titles:
                    if _shares_game_tokens(xbox_game.title, t):
                        for ed in extract_all_editions(t):
                            if ed in _expansion_editions:
                                surfaced_editions.add(ed)
            if not titles:
                continue
            if not any(_shares_game_tokens(xbox_game.title, t) for t in titles):
                continue
            est_price = _extract_price_usd(item) or Decimal("999999.00")
            if all(
                _looks_obviously_rejected_in_prescreen(
                    t,
                    "",
                    xbox_title=xbox_game.title,
                    target_edition=target_edition,
                )
                for t in titles
            ):
                trap_candidates.append((est_price, pid, item))
            elif item.get("from_xbox_code_facet"):
                facet_survivors.append((est_price, pid, item))
            else:
                other_survivors.append((est_price, pid, item))

        facet_survivors.sort(key=lambda pair: (pair[0], pair[1]))
        other_survivors.sort(key=lambda pair: (pair[0], pair[1]))
        trap_candidates.sort(key=lambda pair: (pair[0], pair[1]))

        # Reserve slots for facet keys + other clean candidates + up to 8 cheap traps for audit trail
        facet_cap = max(20, self._prehydrate_limit // 2)
        other_cap = max(20, self._prehydrate_limit // 2)
        top_pre: list[tuple[Decimal, int, dict[str, Any]]] = [
            *facet_survivors[:facet_cap],
            *other_survivors[:other_cap],
            *trap_candidates[:8],
        ]
        list2_map = await self._analyzer.fetch_products_list2([pid for _, pid, _ in top_pre])

        # Pre-screen list2 + title so cheap rentals/accounts/bots don't starve real key candidates
        # out of the paced `/data` hydration budget, while keeping up to 8 cheap traps for audit!
        surviving_for_detail: list[tuple[int, Decimal, int, dict[str, Any], Optional[dict[str, Any]]]] = []
        prescreened_traps: list[tuple[Decimal, int, dict[str, Any], Optional[dict[str, Any]]]] = []

        for est_price, pid, item in top_pre:
            raw_l2 = list2_map.get(pid)
            l2_price = _extract_price_usd(raw_l2) if isinstance(raw_l2, dict) else None
            sort_price = l2_price if l2_price is not None and l2_price > 0 else est_price
            l2_title = html.unescape(
                str(
                    (raw_l2.get("name") if isinstance(raw_l2, dict) else None)
                    or item.get("name_eng")
                    or item.get("name")
                    or item.get("title")
                    or ""
                )
            ).strip()
            l2_desc = str(
                (raw_l2.get("info") if isinstance(raw_l2, dict) else "") or ""
            )

            if isinstance(raw_l2, dict) and (
                raw_l2.get("in_stock") in (0, "0", False)
                or raw_l2.get("is_available") in (0, "0", False)
            ):
                prescreened_traps.append((sort_price, pid, item, raw_l2))
                continue

            if _looks_obviously_rejected_in_prescreen(
                l2_title,
                l2_desc,
                xbox_title=xbox_game.title,
                target_edition=target_edition,
            ):
                prescreened_traps.append((sort_price, pid, item, raw_l2))
                continue

            facet_prio = 0 if item.get("from_xbox_code_facet") else 1
            surviving_for_detail.append((facet_prio, sort_price, pid, item, raw_l2))

        surviving_for_detail.sort(key=lambda tup: (tup[0], tup[1], tup[2]))
        prescreened_traps.sort(key=lambda quad: (quad[0], quad[1]))

        detail_slice = [
            (sort_price, pid, item, raw_l2)
            for _, sort_price, pid, item, raw_l2 in surviving_for_detail[: self._max_detail_fetches]
        ]
        # Keep up to 8 cheap pre-screened traps (from list2/raw) for audit trail without wasting /data calls
        audit_only_traps = prescreened_traps[:8]

        hydrated_details: dict[int, Optional[dict[str, Any]]] = {}
        for idx in range(0, len(detail_slice), 3):
            batch = detail_slice[idx : idx + 3]
            results = await asyncio.gather(
                *(
                    self._analyzer._fetch_product_data(  # noqa: SLF001
                        pid,
                        target_edition=target_edition,
                        match_edition=True,
                    )
                    for _, pid, _, _ in batch
                )
            )
            for (_, pid, _, _), det in zip(batch, results, strict=True):
                hydrated_details[pid] = det

        competitor_listings: list[PlatiRawListing] = []
        for sort_price, pid, item, raw_l2 in [*detail_slice, *audit_only_traps]:
            det = hydrated_details.get(pid)
            sources = list(item.get("_sources") or [])
            if item.get("from_xbox_code_facet") and "xbox_facet" not in sources:
                sources.append("xbox_facet")
            elif not sources:
                sources.append("option_c_search")

            if det is not None:
                raw_sales = int(det.get("sales_count", 0))
                sales_hidden = raw_sales < 0
                competitor_listings.append(
                    PlatiRawListing(
                        product_id=pid,
                        title=det["title"],
                        alt_titles=list(item.get("_alt_titles") or []),
                        price_usd=det["price_usd"],
                        seller_id=det.get("seller_id"),
                        seller_name=det.get("seller_name") or str(item.get("seller_name") or ""),
                        sales_count=max(0, raw_sales),
                        sales_hidden=sales_hidden,
                        month_sales=max(0, _to_int(item.get("month_sales"), default=0)),
                        positive_reviews=max(0, _to_int(det.get("positive_reviews"), default=0)),
                        in_stock=True,
                        category_id=det.get("category_id"),
                        section_id=det.get("section_id"),
                        category_facet_id=_to_int(item.get("facet_id_c"), default=0) or None,
                        id_cb=id_cb or (_to_int(item.get("facet_id_cb"), default=0) or None),
                        from_xbox_code_facet=bool(item.get("from_xbox_code_facet")),
                        description=det.get("description") or "",
                        options=det.get("options"),
                        options_text=det.get("options_text") or "",
                        sources=sources,
                    )
                )
                continue

            # Fall back to list2 or raw candidate data (handling out-of-stock cleanly)
            if isinstance(raw_l2, dict):
                in_stock = raw_l2.get("in_stock") not in (0, "0", False) and raw_l2.get(
                    "is_available"
                ) not in (0, "0", False)
                l2_parsed = parse_product_data_payload(
                    raw_l2,
                    target_edition=target_edition,
                    match_edition=True,
                )
                if l2_parsed is not None:
                    raw_sales = int(l2_parsed.get("sales_count", 0))
                    competitor_listings.append(
                        PlatiRawListing(
                            product_id=pid,
                            title=l2_parsed["title"],
                            alt_titles=list(item.get("_alt_titles") or []),
                            price_usd=l2_parsed["price_usd"],
                            seller_id=l2_parsed.get("seller_id"),
                            seller_name=l2_parsed.get("seller_name")
                            or str(item.get("seller_name") or ""),
                            sales_count=max(0, raw_sales),
                            sales_hidden=raw_sales < 0,
                            month_sales=max(0, _to_int(item.get("month_sales"), default=0)),
                            positive_reviews=max(
                                0, _to_int(l2_parsed.get("positive_reviews"), default=0)
                            ),
                            in_stock=in_stock,
                            category_id=l2_parsed.get("category_id"),
                            section_id=l2_parsed.get("section_id"),
                            category_facet_id=_to_int(item.get("facet_id_c"), default=0) or None,
                            id_cb=id_cb,
                            from_xbox_code_facet=bool(item.get("from_xbox_code_facet")),
                            description=l2_parsed.get("description") or "",
                            options=l2_parsed.get("options"),
                            options_text=l2_parsed.get("options_text") or "",
                            sources=sources,
                        )
                    )
                    continue

                if not in_stock:
                    fallback_title = html.unescape(
                        str(raw_l2.get("name") or item.get("name") or "")
                    ).strip()
                    fallback_price = _extract_price_usd(raw_l2) or sort_price
                    if fallback_title and fallback_price < Decimal("999999.00"):
                        competitor_listings.append(
                            PlatiRawListing(
                                product_id=pid,
                                title=fallback_title,
                                price_usd=fallback_price,
                                seller_id=_to_int(raw_l2.get("id_seller"), default=0) or None,
                                seller_name=str(
                                    raw_l2.get("seller_name") or item.get("seller_name") or ""
                                ),
                                sales_count=max(0, _to_int(raw_l2.get("cnt_sell"), default=0)),
                                sales_hidden=raw_l2.get("cnt_sell_hidden") in (1, "1", True),
                                in_stock=False,
                                category_facet_id=_to_int(item.get("facet_id_c"), default=0)
                                or None,
                                id_cb=id_cb,
                                from_xbox_code_facet=bool(item.get("from_xbox_code_facet")),
                                description=_strip_html(str(raw_l2.get("info") or "")),
                                sources=sources,
                            )
                        )
                    continue

            # If test/minimal candidate has no /data or list2 response, preserve raw item safely
            raw_title = html.unescape(
                str(item.get("name_eng") or item.get("name") or item.get("title") or "")
            ).strip()
            raw_price = _extract_price_usd(item)
            if raw_title and raw_price is not None and raw_price > Decimal("0.00"):
                raw_sales = _to_int(item.get("cnt_sell"), default=0)
                competitor_listings.append(
                    PlatiRawListing(
                        product_id=pid,
                        title=raw_title,
                        alt_titles=list(item.get("_alt_titles") or []),
                        price_usd=raw_price,
                        seller_id=_to_int(item.get("id_seller"), default=0) or None,
                        seller_name=str(item.get("seller_name") or ""),
                        sales_count=max(0, raw_sales),
                        sales_hidden=raw_sales < 0,
                        month_sales=max(0, _to_int(item.get("month_sales"), default=0)),
                        in_stock=item.get("is_available") not in (0, "0", False),
                        category_facet_id=_to_int(item.get("facet_id_c"), default=0) or None,
                        id_cb=id_cb,
                        from_xbox_code_facet=bool(item.get("from_xbox_code_facet")),
                        description=str(item.get("description") or ""),
                        options=item.get("options"),
                        options_text=str(item.get("options_text") or ""),
                        sources=sources,
                    )
                )

        meta = {
            "id_cb": id_cb,
            "id_cs": list(id_cs),
            "cataloguer_q": query_base,
            "edition": target_edition,
            "surfaced_editions": sorted(surfaced_editions),
        }
        return meta, competitor_listings

    async def discover_candidates(
        self,
        *,
        session: Optional[AsyncSession] = None,
        max_candidates: Optional[int] = None,
        seed_sellers: Optional[Sequence[str]] = None,
        excluded_xbox_pids: Optional[set[str]] = None,
        owned_store_title_keys: Optional[set[str]] = None,
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> tuple[list[DiscoveredCandidateCluster], DiscoveryStats]:
        """
        Execute the complete Plati-First discovery pipeline:
          1. Source A: popularity-sorted Xbox catalog (up to 6 pages / 600 products)
          2. Source B (Wave 1): seed + high-volume Source A auto-discovered sellers
             (up to 15 total sellers, up to 200 items per seller)
          3. Cluster & rank candidate ``(base_title, edition)`` tuples, skipping store-owned titles
          4. Source C: Xbox US Store resolution + DisplayCatalog + Option C competitor collection
          5. Source B (Wave 2): auto-discover lowest-priced/high-volume facet sellers
          6. Source D: Xbox US Active Deals Cross-Feed via ``XboxCatalogClient.fetch_deals_and_top_games()``
        """
        resolved_max_candidates = max(
            1,
            int(
                max_candidates
                if max_candidates is not None
                else settings.WINNER_DEFAULT_MAX_CANDIDATES
            ),
        )
        store_xbox_pids = {p.strip().upper() for p in (excluded_xbox_pids or set()) if p}
        store_title_keys = set(owned_store_title_keys or set())

        stats = DiscoveryStats()
        all_listings_by_pid: dict[int, PlatiRawListing] = {}

        def _ingest(items: Sequence[PlatiRawListing]) -> None:
            for item in items:
                prev = all_listings_by_pid.get(item.product_id)
                all_listings_by_pid[item.product_id] = (
                    _merge_raw_listing(prev, item) if prev is not None else item
                )

        _emit_progress(
            progress_cb,
            "[2/4] Discovering candidates (Cataloguer + Seller Spy + Xbox Deals)...",
        )

        # 1. Source A — Popularity-Sorted Xbox Catalog (up to 6 pages / 600 products)
        popular_items = await self.fetch_popular_xbox_catalog()
        stats.source_a_popular_items = len(popular_items)
        _ingest(popular_items)

        # 2. Source B (Wave 1) — Seed Sellers + High-Volume Source A Auto-Discover (up to 15 sellers total)
        seed_id_map = await self.resolve_seed_seller_ids(
            popular_listings=popular_items,
            session=session,
            seed_sellers=seed_sellers,
        )
        stats.seed_sellers_resolved = dict(seed_id_map)
        queried_seller_ids: set[int] = set(seed_id_map.values())

        remaining_total_seller_budget = max(0, self._max_total_sellers - len(seed_id_map))
        effective_auto_budget = min(self._max_auto_sellers, remaining_total_seller_budget)

        # Harvest high-volume non-seed sellers seen in Source A
        pop_seller_scores: dict[int, tuple[int, str]] = {}
        for item in popular_items:
            if not item.seller_id or item.seller_id in queried_seller_ids:
                continue
            if not _is_precluster_xbox_game_candidate(item.title, item.alt_titles):
                continue
            if item.month_sales >= 10 or item.sales_count >= 25:
                prev_score, prev_name = pop_seller_scores.get(item.seller_id, (0, item.seller_name))
                pop_seller_scores[item.seller_id] = (
                    prev_score + max(item.month_sales, 1),
                    prev_name or item.seller_name,
                )

        wave1_auto_budget = max(0, effective_auto_budget // 2)
        wave1_auto_sellers = sorted(
            pop_seller_scores.items(), key=lambda kv: kv[1][0], reverse=True
        )[:wave1_auto_budget]

        seller_tasks: list[tuple[int, str, str]] = [
            (sid, sname, "seed_seller") for sname, sid in seed_id_map.items()
        ]
        for sid, (_, sname) in wave1_auto_sellers:
            queried_seller_ids.add(sid)
            seller_tasks.append((sid, sname, "auto_discovered_seller"))

        if seller_tasks:
            seller_results = await asyncio.gather(
                *(self.fetch_seller_goods(sid, source_tag=tag) for sid, _, tag in seller_tasks)
            )
            for (req_sid, req_name, tag), (_, live_name, items) in zip(
                seller_tasks, seller_results, strict=True
            ):
                if tag == "seed_seller":
                    stats.source_b_seed_sellers_queried += 1
                else:
                    stats.source_b_auto_sellers_discovered += 1
                    stats.auto_discovered_sellers[live_name or req_name or str(req_sid)] = req_sid
                stats.source_b_seller_items += len(items)
                _ingest(items)

        seed_id_set = set(seed_id_map.values())
        clusters = self._build_clusters_from_listings(
            list(all_listings_by_pid.values()),
            seed_seller_ids=seed_id_set,
            stats=stats,
        )
        stats.clusters_formed = len(clusters)
        _emit_progress(
            progress_cb,
            f"[2/4] Discovering candidates (Cataloguer + Seller Spy + Xbox Deals)... -> {stats.clusters_formed} unique clusters",
        )

        ranked_clusters = sorted(
            clusters.values(),
            key=lambda c: (c.popularity_signal, len(c.seed_listings)),
            reverse=True,
        )

        # 3. Source C — Resolve Xbox US Store + Option C Competitors (Wave 1)
        matched_clusters: list[DiscoveredCandidateCluster] = []
        seen_xbox_pids: set[str] = set()
        xbox_cache: dict[tuple[str, str], Optional[XboxGameData]] = {}
        facet_auto_candidates: dict[int, tuple[int, str]] = {}

        async def _resolve_and_enrich(cluster: DiscoveredCandidateCluster) -> bool:
            added_xbox_pid: Optional[str] = None
            try:
                if cluster.cluster_key in store_title_keys:
                    stats.store_owned_excluded_count += 1
                    return False

                cache_k = (cluster.canonical_title.lower(), cluster.edition.lower())
                if cache_k not in xbox_cache:
                    try:
                        xbox_cache[cache_k] = await self._xbox.search_xbox_product_by_title(
                            cluster.canonical_title,
                            edition=cluster.edition,
                        )
                    except (httpx.HTTPError, ValueError) as exc:
                        logger.debug(
                            "Xbox match failed for {!r} ({}): {}",
                            cluster.canonical_title,
                            cluster.edition,
                            exc,
                        )
                        xbox_cache[cache_k] = None

                game = xbox_cache[cache_k]
                stats.clusters_evaluated += 1
                if game is None or not game.is_giftable:
                    stats.xbox_unmatched_or_nongiftable += 1
                    return False

                if game.product_id in seen_xbox_pids:
                    return False
                if (
                    game.product_id in store_xbox_pids
                    or canonical_store_key(game.title, game.edition) in store_title_keys
                ):
                    stats.store_owned_excluded_count += 1
                    return False
                seen_xbox_pids.add(game.product_id)
                added_xbox_pid = game.product_id

                # Batch-refresh DisplayCatalog v7.0 live US pricing & giftable status
                try:
                    refreshed = await self._xbox.fetch_products_by_ids([game.product_id])
                    if refreshed:
                        game = refreshed[0]
                except (httpx.HTTPError, ValueError) as exc:
                    logger.debug("DisplayCatalog refresh failed for {}: {}", game.product_id, exc)

                if not game.is_giftable:
                    stats.xbox_unmatched_or_nongiftable += 1
                    return False

                stats.xbox_matched_giftable += 1
                meta, comp_listings = await self._collect_option_c_competitors(
                    game,
                    cluster_seed_listings=cluster.seed_listings,
                )

                # Harvest newly discovered lowest-priced / high-volume Xbox Code sellers
                for rank_idx, comp in enumerate(comp_listings):
                    if not comp.seller_id or comp.seller_id in queried_seller_ids:
                        continue
                    if comp.from_xbox_code_facet and (rank_idx < 3 or comp.sales_count >= 25):
                        score = (10 if rank_idx < 3 else 0) + min(comp.sales_count, 100)
                        prev_sc, prev_nm = facet_auto_candidates.get(
                            comp.seller_id, (0, comp.seller_name)
                        )
                        facet_auto_candidates[comp.seller_id] = (
                            prev_sc + score,
                            prev_nm or comp.seller_name,
                        )

                cluster.xbox_game = game
                cluster.competitor_listings = comp_listings
                cluster.id_cb = meta.get("id_cb")
                cluster.id_cs = list(meta.get("id_cs") or [])
                cluster.cataloguer_q = str(meta.get("cataloguer_q") or cluster.canonical_title)
                matched_clusters.append(cluster)

                # Xbox Edition Expansion: when a Standard base game matches on Plati,
                # check Deluxe/Gold/Ultimate editions on Xbox US when surfaced in Plati titles.
                if (cluster.edition or "Standard") == "Standard" and len(matched_clusters) < resolved_max_candidates:
                    surfaced_eds: set[str] = set(meta.get("surfaced_editions") or [])
                    for listing in all_listings_by_pid.values():
                        if _shares_game_tokens(game.title, listing.title):
                            for ed in extract_all_editions(listing.title):
                                if ed in {"Deluxe", "Gold", "Ultimate"}:
                                    surfaced_eds.add(ed)
                    for ed in sorted(surfaced_eds):
                        if len(matched_clusters) >= resolved_max_candidates:
                            break
                        ed_ckey = canonical_store_key(cluster.canonical_title, ed)
                        if ed_ckey in store_title_keys:
                            continue
                        try:
                            ed_game = await self._xbox.search_xbox_product_by_title(
                                cluster.canonical_title,
                                edition=ed,
                            )
                            if ed_game is None:
                                continue
                            if (
                                ed_game.product_id in seen_xbox_pids
                                or ed_game.product_id in store_xbox_pids
                                or canonical_store_key(ed_game.title, ed_game.edition or ed) in store_title_keys
                            ):
                                continue
                            resolved_ed = ed_game.edition or extract_edition(ed_game.title)
                            if resolved_ed != ed:
                                continue
                            try:
                                refreshed_ed = await self._xbox.fetch_products_by_ids([ed_game.product_id])
                                if refreshed_ed:
                                    ed_game = refreshed_ed[0]
                            except (httpx.HTTPError, ValueError):
                                pass
                            if not ed_game.is_giftable:
                                continue
                            seen_xbox_pids.add(ed_game.product_id)
                            ed_meta, ed_comps = await self._collect_option_c_competitors(
                                ed_game,
                                cluster_seed_listings=[],
                            )
                            stats.edition_expansions += 1
                            stats.clusters_evaluated += 1
                            stats.xbox_matched_giftable += 1
                            matched_clusters.append(
                                DiscoveredCandidateCluster(
                                    cluster_key=canonical_store_key(ed_game.title, resolved_ed),
                                    canonical_title=ed_game.title,
                                    edition=resolved_ed,
                                    xbox_game=ed_game,
                                    seed_listings=[],
                                    competitor_listings=ed_comps,
                                    id_cb=ed_meta.get("id_cb"),
                                    id_cs=list(ed_meta.get("id_cs") or []),
                                    cataloguer_q=str(ed_meta.get("cataloguer_q") or ed_game.title),
                                    discovered_via=[*cluster.discovered_via, "xbox_edition_expansion"],
                                    popularity_signal=max(10, cluster.popularity_signal - 5),
                                )
                            )
                        except Exception as ed_exc:
                            logger.debug(
                                "Edition expansion {} ({}) skipped: {}",
                                cluster.canonical_title,
                                ed,
                                ed_exc,
                            )
                return True
            except Exception as exc:
                if added_xbox_pid is not None:
                    seen_xbox_pids.discard(added_xbox_pid)
                stats.skipped_errors += 1
                logger.warning(
                    "Skipping candidate {!r} ({}) during discovery enrichment: {}",
                    cluster.canonical_title,
                    cluster.edition,
                    exc,
                )
                return False

        initial_probe_cap = min(
            len(ranked_clusters),
            max(resolved_max_candidates * 2, resolved_max_candidates + 10),
        )
        probe_slice = ranked_clusters[:initial_probe_cap]
        total_probe = len(probe_slice)
        for probe_idx, cluster in enumerate(probe_slice, start=1):
            if len(matched_clusters) >= resolved_max_candidates:
                break
            before_errors = stats.skipped_errors
            matched = await _resolve_and_enrich(cluster)
            if progress_cb is not None:
                if matched:
                    _emit_progress(
                        progress_cb,
                        f"[2/4] Enriching [{probe_idx}/{total_probe}] {cluster.canonical_title} ({cluster.edition}) -> matched ({len(cluster.competitor_listings)} comps)",
                    )
                elif stats.skipped_errors > before_errors:
                    _emit_progress(
                        progress_cb,
                        f"[2/4] Enriching [{probe_idx}/{total_probe}] {cluster.canonical_title} ({cluster.edition}) -> skip (enrichment error)",
                    )
                else:
                    _emit_progress(
                        progress_cb,
                        f"[2/4] Enriching [{probe_idx}/{total_probe}] {cluster.canonical_title} ({cluster.edition}) -> skip (unmatched/owned)",
                    )

        # 4. Source B (Wave 2) — Spy newly auto-discovered facet sellers if capacity remains
        wave2_budget = max(0, effective_auto_budget - wave1_auto_budget)
        if wave2_budget > 0 and facet_auto_candidates:
            wave2_sellers = sorted(
                facet_auto_candidates.items(), key=lambda kv: kv[1][0], reverse=True
            )[:wave2_budget]
            w2_tasks: list[tuple[int, str]] = []
            for sid, (_, sname) in wave2_sellers:
                queried_seller_ids.add(sid)
                w2_tasks.append((sid, sname))

            w2_results = await asyncio.gather(
                *(
                    self.fetch_seller_goods(sid, source_tag="auto_discovered_facet_seller")
                    for sid, _ in w2_tasks
                )
            )
            w2_new_listings: list[PlatiRawListing] = []
            for (req_sid, req_name), (_, live_name, items) in zip(
                w2_tasks, w2_results, strict=True
            ):
                stats.source_b_auto_sellers_discovered += 1
                stats.auto_discovered_sellers[live_name or req_name or str(req_sid)] = req_sid
                stats.source_b_seller_items += len(items)
                for it in items:
                    if it.product_id not in all_listings_by_pid:
                        w2_new_listings.append(it)
                _ingest(items)

            if len(matched_clusters) < resolved_max_candidates and w2_new_listings:
                extra_clusters = self._build_clusters_from_listings(
                    w2_new_listings,
                    seed_seller_ids=seed_id_set,
                    stats=stats,
                )
                extra_probed = 0
                extra_probe_limit = max(5, resolved_max_candidates)
                for extra in sorted(
                    extra_clusters.values(),
                    key=lambda c: c.popularity_signal,
                    reverse=True,
                ):
                    if (
                        len(matched_clusters) >= resolved_max_candidates
                        or extra_probed >= extra_probe_limit
                    ):
                        break
                    if extra.cluster_key in clusters:
                        continue
                    clusters[extra.cluster_key] = extra
                    stats.clusters_formed = len(clusters)
                    extra_probed += 1
                    matched_extra = await _resolve_and_enrich(extra)
                    if matched_extra:
                        _emit_progress(
                            progress_cb,
                            f"[2/4] Wave 2 matched {extra.canonical_title} ({extra.edition}) -> {len(extra.competitor_listings)} comps",
                        )

        # 5. Source D — Xbox US Expanded Catalog & Active Deals Cross-Feed
        if len(matched_clusters) < resolved_max_candidates:
            source_d_games: list[XboxGameData] = []
            used_expanded_feed = False
            deal_limit = min(180, max(80, resolved_max_candidates * 2))

            expanded_fn = getattr(self._xbox, "fetch_expanded_catalog", None)
            if callable(expanded_fn):
                try:
                    exp_params = inspect.signature(expanded_fn).parameters
                    exp_kw = any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in exp_params.values()
                    )
                    if exp_kw or "max_items" in exp_params:
                        maybe_exp = expanded_fn(max_items=deal_limit)
                    else:
                        maybe_exp = expanded_fn()
                    if inspect.isawaitable(maybe_exp):
                        res_exp = await maybe_exp
                        if isinstance(res_exp, list) and res_exp:
                            source_d_games = res_exp
                            used_expanded_feed = True
                except Exception as exc:
                    logger.debug("Source D fetch_expanded_catalog fallback: {}", exc)

            if not source_d_games:
                deals_fn = getattr(self._xbox, "fetch_deals_and_top_games", None)
                if callable(deals_fn):
                    try:
                        params = inspect.signature(deals_fn).parameters
                        accepts_kw = any(
                            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
                        )
                        if accepts_kw or ("deals_only" in params and "max_items" in params):
                            maybe_deals = deals_fn(deals_only=False, max_items=deal_limit)
                        else:
                            maybe_deals = deals_fn()
                        if inspect.isawaitable(maybe_deals):
                            res_deals = await maybe_deals
                            if isinstance(res_deals, list):
                                source_d_games = res_deals
                    except Exception as exc:
                        logger.debug("Source D Xbox US Deals cross-feed fallback: {}", exc)

            # Interleave biggest discounted deals and full-price/pre-order evergreen titles
            # so non-discounted US titles always enter evaluation alongside deals.
            def _deal_discount_usd(g: XboxGameData) -> Decimal:
                if g.is_on_sale and g.us_sale_price_usd is not None:
                    return max(Decimal("0.00"), g.us_list_price_usd - g.us_sale_price_usd)
                return Decimal("0.00")

            discounted_d = sorted(
                [g for g in source_d_games if g.is_on_sale and g.us_sale_price_usd is not None],
                key=_deal_discount_usd,
                reverse=True,
            )
            evergreen_d = [
                g for g in source_d_games if not (g.is_on_sale and g.us_sale_price_usd is not None)
            ]
            ordered_source_d: list[XboxGameData] = []
            for idx in range(max(len(discounted_d), len(evergreen_d))):
                if idx < len(discounted_d):
                    ordered_source_d.append(discounted_d[idx])
                if idx < len(evergreen_d):
                    ordered_source_d.append(evergreen_d[idx])

            for game in ordered_source_d:
                if len(matched_clusters) >= resolved_max_candidates:
                    break
                added_deal_pid: Optional[str] = None
                try:
                    if not getattr(game, "is_giftable", True):
                        continue
                    if game.product_id in seen_xbox_pids:
                        continue
                    ckey = canonical_store_key(game.title, game.edition)
                    if game.product_id in store_xbox_pids or ckey in store_title_keys:
                        stats.store_owned_excluded_count += 1
                        continue
                    seen_xbox_pids.add(game.product_id)
                    added_deal_pid = game.product_id

                    meta, comp_listings = await self._collect_option_c_competitors(
                        game,
                        cluster_seed_listings=[],
                    )

                    stats.source_d_xbox_deals += 1
                    if used_expanded_feed or not game.is_on_sale:
                        stats.source_d_xbox_expanded += 1
                    stats.clusters_evaluated += 1
                    stats.xbox_matched_giftable += 1
                    via_tag = (
                        "xbox_deals_cross_feed"
                        if (game.is_on_sale and game.us_sale_price_usd is not None)
                        else "xbox_expanded_catalog"
                    )
                    matched_clusters.append(
                        DiscoveredCandidateCluster(
                            cluster_key=ckey,
                            canonical_title=game.title,
                            edition=game.edition or extract_edition(game.title),
                            xbox_game=game,
                            seed_listings=[],
                            competitor_listings=comp_listings,
                            id_cb=meta.get("id_cb"),
                            id_cs=list(meta.get("id_cs") or []),
                            cataloguer_q=str(meta.get("cataloguer_q") or game.title),
                            discovered_via=[via_tag],
                            popularity_signal=15,
                        )
                    )
                    _emit_progress(
                        progress_cb,
                        f"[2/4] Source D matched ({via_tag}): {game.title} ({game.edition}) -> {len(comp_listings)} comps",
                    )
                except Exception as exc:
                    if added_deal_pid is not None:
                        seen_xbox_pids.discard(added_deal_pid)
                    stats.skipped_errors += 1
                    logger.warning(
                        "Skipping Source D candidate {!r} ({}) during discovery enrichment: {}",
                        getattr(game, "title", "?"),
                        getattr(game, "product_id", "?"),
                        exc,
                    )
                    continue

        if stats.store_owned_excluded_count > 0:
            logger.info(
                "PlatiFirstDiscovery excluded {} candidate(s) already owned in live Digiseller store.",
                stats.store_owned_excluded_count,
            )

        return matched_clusters, stats
