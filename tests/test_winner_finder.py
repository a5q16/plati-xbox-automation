"""
tests/test_winner_finder.py
===========================
Comprehensive unit & integration tests for Phase 3 `winner_finder`:
  1. Plati-First discovery + Seed & auto-discovered seller deduplication
  2. 4-layer classifier catching bots, DiscountStore accounts, Blvckgamer
     activations, named DLCs, while passing benign "Red Dead Redemption 1"
     and real Digiseller sample fixtures (5957900.json / 5997931.json)
  3. Groq LLM fallback invoked ONLY on ambiguous/price-anomalous listings,
     strict Pydantic JSON validation, and fail-closed on <0.80 / HTTP / missing key
  4. Tiered Profit Gate ($25 high-velocity $2.10 PASS; $25 slow $2.10 FAIL;
     $65 high-velocity $2.50 FAIL; $65 $4.10 PASS) + Gate 5 active/ignored skip
  5. CompetitorPriceHistory persistence, sales_delta_24h computation,
     PLATI_COMP_CACHE (incl. excluded_pids), EvidenceCard formatting, and CLI SQLite banner
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

from aiogram.types import InlineKeyboardMarkup
from cryptography.fernet import Fernet
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from scripts.run_winner_finder import print_sqlite_warning_if_needed
from src.core.config import settings
from src.core.crypto import encrypt
from src.core.pricing import calculate_net_profit
from src.core.schemas import XboxGameData
from src.db.models import (
    Base,
    CompetitorPriceHistory,
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.market_scanner.plati_analyzer import parse_product_data_payload
from src.modules.winner_finder.classifier import (
    FourLayerClassifier,
    GroqClassifierClient,
)
from src.modules.winner_finder.demand import (
    CompetitorSnapshotInput,
    compute_historical_demand_metrics,
    fetch_product_reviews_7d,
    record_competitor_snapshots,
)
from src.modules.winner_finder.discovery import (
    PlatiFirstDiscovery,
    normalize_canonical_cluster_key,
)
from src.modules.winner_finder.engine import (
    WinnerFinderEngine,
    evaluate_profit_tier,
)
from src.modules.winner_finder.evidence_card import (
    format_evidence_card,
    send_evidence_card,
)
from src.modules.winner_finder.schemas import (
    DiscoveredCandidateCluster,
    PlatiRawListing,
)

ADMIN_ID = 987654321


class RecordingBot:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str, InlineKeyboardMarkup | None]] = []

    async def send_message(
        self,
        chat_id: int,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        **_: Any,
    ) -> MagicMock:
        self.sent.append((chat_id, text, reply_markup))
        return MagicMock()


@pytest.fixture
async def db_setup(tmp_path: Path):
    db_path = tmp_path / "winner_finder_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory() -> AsyncGenerator[AsyncSession, None]:
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    yield session_factory
    await engine.dispose()


@pytest.fixture
def wf_settings(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "MIN_NET_PROFIT_USD", 3.50)
    monkeypatch.setattr(settings, "WINNER_LOW_TICKET_MAX_PRICE_USD", Decimal("50.00"))
    monkeypatch.setattr(settings, "WINNER_LOW_TICKET_MIN_PROFIT_USD", Decimal("1.75"))
    monkeypatch.setattr(settings, "WINNER_HIGH_VELOCITY_REVIEWS_7D", 3)
    monkeypatch.setattr(settings, "WINNER_HIGH_VELOCITY_SALES_DELTA_24H", 2)
    monkeypatch.setattr(settings, "WINNER_LLM_CONFIDENCE_THRESHOLD", 0.80)
    monkeypatch.setattr(settings, "LLM_API_BASE_URL", "https://api.groq.com/openai/v1")
    monkeypatch.setattr(settings, "LLM_MODEL", "openai/gpt-oss-120b")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-groq-key")


# ------------------------------------------------------------------ #
#  1. Plati-First Discovery + Seed & Auto-Discover Seller Spy          #
# ------------------------------------------------------------------ #


async def test_plati_first_discovery_seed_and_auto_discover_dedup(wf_settings):
    seller_calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)

        # Source A: Popularity-sorted cataloguer
        if "api.digiseller.com/api/cataloguer/front/products" in url:
            if "sortBy=popular" in url:
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "content": {
                            "total_count": 2,
                            "items": [
                                {
                                    "product_id": 5957900,
                                    "name": [
                                        {
                                            "locale": "en-US",
                                            "value": "Grand Theft Auto VI Ultimate Edition XBOX SERIES XS KEY",
                                        }
                                    ],
                                    "price": 87.70,
                                    "currency": "USD",
                                    "month_sales": 1200,
                                    "total_sales": 1400,
                                    "hide_total_sales": False,
                                    "seller_id": 278387,
                                    "seller_name": "LMAO_94",
                                },
                                {
                                    "product_id": 6329824,
                                    "name": [
                                        {
                                            "locale": "en-US",
                                            "value": "Grand Theft Auto VI Ultimate Edition - GTA 6 XBOX Key",
                                        }
                                    ],
                                    "price": 84.55,
                                    "currency": "USD",
                                    "month_sales": 286,
                                    "total_sales": 297,
                                    "hide_total_sales": False,
                                    "seller_id": 876706,
                                    "seller_name": "GameBis",  # non-seed high-volume seller
                                },
                            ],
                        },
                    },
                )
            return httpx.Response(200, json={"retval": 0, "content": {"items": []}})

        # Source B: seller_goods.asp XML (both seed LMAO_94 and auto-discovered GameBis)
        if "plati.market/xml/seller_goods.asp" in url:
            body = request.content.decode("utf-8")
            if "<id_seller>278387</id_seller>" in body:
                seller_calls.append(278387)
                # Duplicate PID 5957900 + a new game only from LMAO_94
                xml = (
                    '<?xml version="1.0" encoding="utf-8"?>'
                    "<digiseller.response><retval>0</retval>"
                    "<id_seller>278387</id_seller><name_seller><![CDATA[LMAO_94]]></name_seller>"
                    "<rows>"
                    "<row><id_goods>5957900</id_goods>"
                    "<name_goods><![CDATA[Grand Theft Auto VI Ultimate Edition XBOX KEY]]></name_goods>"
                    "<price>87,70</price><currency>USD</currency><cnt_sell>1400</cnt_sell><cnt_sell_hidden>0</cnt_sell_hidden></row>"
                    "<row><id_goods>5997931</id_goods>"
                    "<name_goods><![CDATA[EA SPORTS FC 27 Standard Edition XBOX KEY]]></name_goods>"
                    "<price>32,00</price><currency>USD</currency><cnt_sell>500</cnt_sell><cnt_sell_hidden>0</cnt_sell_hidden></row>"
                    "</rows></digiseller.response>"
                )
                return httpx.Response(200, text=xml, headers={"Content-Type": "application/xml"})

            if "<id_seller>876706</id_seller>" in body:
                seller_calls.append(876706)
                # Duplicate PID 6329824 + comma decimal price
                xml = (
                    '<?xml version="1.0" encoding="utf-8"?>'
                    "<digiseller.response><retval>0</retval>"
                    "<id_seller>876706</id_seller><name_seller><![CDATA[GameBis]]></name_seller>"
                    "<rows>"
                    "<row><id_goods>6329824</id_goods>"
                    "<name_goods><![CDATA[Grand Theft Auto VI Ultimate Edition XBOX KEY]]></name_goods>"
                    "<price>84,55</price><currency>USD</currency><cnt_sell>297</cnt_sell><cnt_sell_hidden>0</cnt_sell_hidden></row>"
                    "</rows></digiseller.response>"
                )
                return httpx.Response(200, text=xml, headers={"Content-Type": "application/xml"})

        # Xbox US Store autosuggest
        if "displaycatalog.mp.microsoft.com/v7.0/productFamilies/autosuggest" in url:
            q = (request.url.params.get("query") or "").lower()
            if "grand theft auto" in q:
                return httpx.Response(
                    200, json={"Results": [{"Products": [{"ProductId": "9NGTA6ULT001"}]}]}
                )
            if "fc 27" in q:
                return httpx.Response(
                    200, json={"Results": [{"Products": [{"ProductId": "9NFC27STD001"}]}]}
                )
            return httpx.Response(200, json={"Results": []})

        # DisplayCatalog v7.0
        if "displaycatalog.mp.microsoft.com/v7.0/products" in url:
            big_ids = request.url.params.get("bigIds", "")
            prods = []
            if "9NGTA6ULT001" in big_ids:
                prods.append(
                    {
                        "ProductId": "9NGTA6ULT001",
                        "ProductType": "Game",
                        "LocalizedProperties": [
                            {"ProductTitle": "Grand Theft Auto VI: Ultimate Edition"}
                        ],
                        "DisplaySkuAvailabilities": [
                            {
                                "Sku": {"SkuType": "Full", "Properties": {"IsGiftable": True}},
                                "Availabilities": [
                                    {
                                        "Actions": ["Purchase", "Gift"],
                                        "OrderManagementData": {
                                            "Price": {
                                                "CurrencyCode": "USD",
                                                "ListPrice": 79.99,
                                                "MSRP": 99.99,
                                            }
                                        },
                                        "Conditions": {
                                            "EndDate": "2027-01-01T00:00:00Z",
                                            "ClientConditions": {
                                                "AllowedPlatforms": [
                                                    {"PlatformName": "Windows.Xbox"}
                                                ]
                                            },
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                )
            if "9NFC27STD001" in big_ids:
                prods.append(
                    {
                        "ProductId": "9NFC27STD001",
                        "ProductType": "Game",
                        "LocalizedProperties": [{"ProductTitle": "EA SPORTS FC 27"}],
                        "DisplaySkuAvailabilities": [
                            {
                                "Sku": {"SkuType": "Full", "Properties": {"IsGiftable": True}},
                                "Availabilities": [
                                    {
                                        "Actions": ["Purchase", "Gift"],
                                        "OrderManagementData": {
                                            "Price": {
                                                "CurrencyCode": "USD",
                                                "ListPrice": 24.99,
                                                "MSRP": 69.99,
                                            }
                                        },
                                        "Conditions": {
                                            "EndDate": "2027-01-01T00:00:00Z",
                                            "ClientConditions": {
                                                "AllowedPlatforms": [
                                                    {"PlatformName": "Windows.Xbox"}
                                                ]
                                            },
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                )
            return httpx.Response(200, json={"Products": prods})

        # Plati suggest & /games/ & block_goods
        if "plati.market/api/suggest.ashx" in url:
            q = (request.url.params.get("q") or "").lower()
            if "grand theft auto" in q:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "type": "Games",
                            "name": "Grand Theft Auto VI",
                            "link": "/games/grand-theft-auto-vi/2001/",
                        }
                    ],
                )
            return httpx.Response(200, json=[])

        if "plati.market/games/product/2001" in url:
            html_page = (
                '<div id="cat_selector">'
                '<input class="id_c_radios" value="9001" data-name="Xbox Code Ultimate Edition">'
                "</div>"
            )
            return httpx.Response(200, text=html_page)

        if "plati.market/asp/block_goods_category_2.asp" in url:
            block_html = (
                '2|84.55|87.70|<li class="section-list__item">'
                '<a class="card" title="Grand Theft Auto VI Ultimate Edition" product_id="6329824"></a>'
                '<span class="title-bold">84.55</span></li>'
                '<li class="section-list__item">'
                '<a class="card" title="Grand Theft Auto VI Ultimate Edition" product_id="5957900"></a>'
                '<span class="title-bold">87.70</span></li>'
            )
            return httpx.Response(200, text=block_html)

        if "api.digiseller.ru/api/products/list2" in url:
            return httpx.Response(
                200,
                json={
                    "products": [
                        {
                            "id": 6329824,
                            "name": "Grand Theft Auto VI Ultimate Edition XBOX Key",
                            "price_usd": 84.55,
                            "cnt_sell": 297,
                            "id_seller": 876706,
                            "seller_name": "GameBis",
                            "in_stock": 1,
                            "info": "25-digit Xbox digital key",
                        },
                        {
                            "id": 5957900,
                            "name": "Grand Theft Auto VI Ultimate Edition XBOX Key",
                            "price_usd": 87.70,
                            "cnt_sell": 1400,
                            "id_seller": 278387,
                            "seller_name": "LMAO_94",
                            "in_stock": 1,
                            "info": "25-digit Xbox digital key",
                        },
                        {
                            "id": 5997931,
                            "name": "EA SPORTS FC 27 Standard Edition XBOX Key",
                            "price_usd": 32.00,
                            "cnt_sell": 500,
                            "id_seller": 278387,
                            "seller_name": "LMAO_94",
                            "in_stock": 1,
                            "info": "25-digit Xbox digital key",
                        },
                    ]
                },
            )

        if "api.digiseller.ru/api/products/" in url and url.endswith("/data") or "/data?" in url:
            if "/6329824/data" in url:
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "product": {
                            "id": 6329824,
                            "name": "Grand Theft Auto VI Ultimate Edition XBOX Key",
                            "prices": {"default": {"USD": 84.55}},
                            "is_available": 1,
                            "info": "Official 25-digit Xbox key",
                            "statistics": {"sales": 297, "good_reviews": 30},
                            "seller": {"id": 876706, "name": "GameBis"},
                        },
                    },
                )
            if "/5957900/data" in url:
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "product": {
                            "id": 5957900,
                            "name": "Grand Theft Auto VI Ultimate Edition XBOX Key",
                            "prices": {"default": {"USD": 87.70}},
                            "is_available": 1,
                            "info": "Official 25-digit Xbox key",
                            "statistics": {"sales": 1400, "good_reviews": 150},
                            "seller": {"id": 278387, "name": "LMAO_94"},
                        },
                    },
                )
            if "/5997931/data" in url:
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "product": {
                            "id": 5997931,
                            "name": "EA SPORTS FC 27 Standard Edition XBOX Key",
                            "prices": {"default": {"USD": 32.00}},
                            "is_available": 1,
                            "info": "Official 25-digit Xbox key",
                            "statistics": {"sales": 500, "good_reviews": 45},
                            "seller": {"id": 278387, "name": "LMAO_94"},
                        },
                    },
                )

        return httpx.Response(404, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        discovery = PlatiFirstDiscovery(
            client,
            popular_pages=1,
            max_auto_sellers=2,
            min_delay_s=0.0,
        )
        clusters, stats = await discovery.discover_candidates(
            max_candidates=10,
            seed_sellers=["LMAO_94"],
        )

    assert stats.source_a_popular_items == 2
    assert stats.source_b_seed_sellers_queried == 1
    assert stats.source_b_auto_sellers_discovered >= 1
    assert "GameBis" in stats.auto_discovered_sellers
    assert 278387 in seller_calls
    assert 876706 in seller_calls
    assert stats.xbox_matched_giftable == 2

    by_xbox = {c.xbox_game.product_id: c for c in clusters if c.xbox_game is not None}
    assert set(by_xbox.keys()) == {"9NGTA6ULT001", "9NFC27STD001"}

    gta_cluster = by_xbox["9NGTA6ULT001"]
    gta_comp_pids = [c.product_id for c in gta_cluster.competitor_listings]
    # Deduplicated across Source A, Source B, and Source C
    assert len(gta_comp_pids) == len(set(gta_comp_pids))
    assert set(gta_comp_pids) == {6329824, 5957900}

    # Verify cluster normalization collapses GTA VI / GTA 6 / FC27 variants cleanly
    k1, _, ed1 = normalize_canonical_cluster_key("GTA 6 Ultimate Edition XBOX Key")
    k2, _, ed2 = normalize_canonical_cluster_key("Grand Theft Auto VI: Ultimate Edition")
    assert k1 == k2
    assert ed1 == ed2 == "Ultimate"


# ------------------------------------------------------------------ #
#  2. 4-Layer Classifier Deterministic + Real Sample Coverage          #
# ------------------------------------------------------------------ #


async def test_four_layer_classifier_deterministic_traps_and_benign_first_entry(wf_settings):
    llm_mock = MagicMock(spec=GroqClassifierClient)
    llm_mock.is_configured = True
    llm_mock.classify = AsyncMock()
    clf = FourLayerClassifier(llm_client=llm_mock, use_llm=True)

    # A. Trading bot ("$3.63 FC27 Trader — trading bot") -> service_or_bot, 0 LLM calls
    bot_verdict = await clf.classify_listing(
        xbox_title="EA SPORTS FC 27",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("24.99"),
        listing=PlatiRawListing(
            product_id=700001,
            title="FC27 Trader — trading bot XBOX",
            price_usd=Decimal("3.63"),
            seller_name="BotShop",
            from_xbox_code_facet=True,
        ),
    )
    assert bot_verdict.passed is False
    assert bot_verdict.delivery_type == "service_or_bot"
    assert bot_verdict.llm_invoked is False

    # B. DiscountStore account with credential options -> account, 0 LLM calls
    acc_verdict = await clf.classify_listing(
        xbox_title="Warhammer 40,000: Space Marine 2",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("34.99"),
        listing=PlatiRawListing(
            product_id=6259258,
            title="Warhammer 40,000: Space Marine 2 XBOX Key",
            price_usd=Decimal("8.99"),
            seller_name="DiscountStore",
            options=[
                {"label": "Email Xbox profile", "type": "text", "required": 1},
                {"label": "Pass Xbox profile", "type": "text", "required": 1},
            ],
            from_xbox_code_facet=True,
        ),
    )
    assert acc_verdict.passed is False
    assert acc_verdict.delivery_type == "account"
    assert acc_verdict.llm_invoked is False

    # C. Blvckgamer option-hidden activation -> activation, 0 LLM calls
    act_verdict = await clf.classify_listing(
        xbox_title="ARC Raiders",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("39.99"),
        listing=PlatiRawListing(
            product_id=5493519,
            title="ARC Raiders (XBOX+PC) - Activation",
            price_usd=Decimal("28.89"),
            seller_name="Blvckgamer",
            options=[
                {
                    "label": "Delivery method",
                    "type": "radio",
                    "required": 1,
                    "variants": [{"text": "Activation on my Microsoft account", "default": 1}],
                }
            ],
            from_xbox_code_facet=True,
        ),
    )
    assert act_verdict.passed is False
    assert act_verdict.delivery_type == "activation"
    assert act_verdict.llm_invoked is False

    # D. Named DLC ("Blood and Wine") -> dlc, 0 LLM calls
    dlc_verdict = await clf.classify_listing(
        xbox_title="The Witcher 3: Wild Hunt",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("19.99"),
        listing=PlatiRawListing(
            product_id=5587025,
            title="THE WITCHER 3: WILD HUNT – BLOOD AND WINE XBOX KEY",
            price_usd=Decimal("8.34"),
            seller_name="GamesSales",
            from_xbox_code_facet=True,
        ),
    )
    assert dlc_verdict.passed is False
    assert dlc_verdict.delivery_type == "dlc"
    assert dlc_verdict.llm_invoked is False

    # E. Legitimate "Red Dead Redemption 1 XBOX Key" passes when target is "Red Dead Redemption"
    rdr1_verdict = await clf.classify_listing(
        xbox_title="Red Dead Redemption",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("29.99"),
        listing=PlatiRawListing(
            product_id=880001,
            title="Red Dead Redemption 1 XBOX Key",
            price_usd=Decimal("18.00"),
            seller_name="NeMeNi",
            from_xbox_code_facet=True,
        ),
    )
    assert rdr1_verdict.passed is True
    assert rdr1_verdict.delivery_type == "key_25digit"
    assert rdr1_verdict.llm_invoked is False

    # F. "Red Dead Redemption 1 XBOX Key" MUST fail when target IS "Red Dead Redemption 2"
    rdr2_mismatch = await clf.classify_listing(
        xbox_title="Red Dead Redemption 2",
        target_edition="Standard",
        xbox_us_effective_price=Decimal("29.99"),
        listing=PlatiRawListing(
            product_id=880001,
            title="Red Dead Redemption 1 XBOX Key",
            price_usd=Decimal("18.00"),
            seller_name="NeMeNi",
            from_xbox_code_facet=True,
        ),
    )
    assert rdr2_mismatch.passed is False
    assert rdr2_mismatch.rejection_reason == "wrong_sequel_digit"

    # G. Real repository Digiseller sample fixtures (5957900.json & 5997931.json) PASS
    for fname, xt, xe, xp in (
        ("data/competitor_samples/5957900.json", "Grand Theft Auto VI: Ultimate Edition", "Ultimate", Decimal("99.99")),
        ("data/competitor_samples/5997931.json", "EA SPORTS FC 27", "Standard", Decimal("69.99")),
    ):
        raw_json = json.loads(Path(fname).read_text(encoding="utf-8"))
        parsed = parse_product_data_payload(raw_json, target_edition=xe, match_edition=True)
        assert parsed is not None
        sample_listing = PlatiRawListing(
            product_id=parsed["product_id"],
            title=parsed["title"],
            price_usd=parsed["price_usd"],
            seller_id=parsed["seller_id"],
            seller_name=parsed["seller_name"],
            sales_count=parsed["sales_count"],
            description=parsed["description"],
            options=parsed["options"],
            options_text=parsed["options_text"],
            from_xbox_code_facet=True,
        )
        sample_verdict = await clf.classify_listing(
            xbox_title=xt,
            target_edition=xe,
            xbox_us_effective_price=xp,
            listing=sample_listing,
        )
        assert sample_verdict.passed is True
        assert sample_verdict.delivery_type == "key_25digit"

    # Confirm Groq LLM was NEVER called on any settled deterministic case
    assert llm_mock.classify.await_count == 0


# ------------------------------------------------------------------ #
#  3. Groq LLM Fallback: Anomaly/Ambiguous Only + Fail-Closed Rules    #
# ------------------------------------------------------------------ #


async def test_groq_llm_fallback_selective_and_fail_closed(wf_settings, monkeypatch):
    llm_calls: list[dict[str, Any]] = []
    next_response_factory = {"fn": None}

    def handler(request: httpx.Request) -> httpx.Response:
        llm_calls.append(json.loads(request.content.decode("utf-8")))
        return next_response_factory["fn"](request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        llm_client = GroqClassifierClient(client, min_delay_s=0.0)
        clf = FourLayerClassifier(llm_client=llm_client, use_llm=True)

        # 1. Normal settled key_25digit -> 0 LLM calls
        normal_v = await clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("40.00"),
            listing=PlatiRawListing(
                product_id=101,
                title="Elden Ring XBOX Series X|S Key",
                price_usd=Decimal("28.00"),
                from_xbox_code_facet=True,
            ),
        )
        assert normal_v.passed is True
        assert len(llm_calls) == 0

        # 2. Price-anomalous (<0.45 * Xbox US) but LLM validates key_25digit with conf=0.92 -> PASS
        next_response_factory["fn"] = lambda _req: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "product_match": True,
                                    "edition_match": True,
                                    "platform_match": True,
                                    "region_match": True,
                                    "delivery_type": "key_25digit",
                                    "confidence": 0.92,
                                    "rejection_reason": "",
                                }
                            )
                        }
                    }
                ]
            },
        )
        anom_pass = await clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("60.00"),
            listing=PlatiRawListing(
                product_id=102,
                title="Elden Ring XBOX Series X|S Key (Argentina)",
                price_usd=Decimal("18.00"),  # < 0.45 * 60 = $27.00
                from_xbox_code_facet=True,
            ),
        )
        assert anom_pass.passed is True
        assert anom_pass.is_price_anomaly is True
        assert anom_pass.llm_invoked is True
        assert anom_pass.confidence == pytest.approx(0.92)
        assert len(llm_calls) == 1
        assert llm_calls[0]["response_format"] == {"type": "json_object"}

        # 3. Ambiguous listing with low confidence (<0.80) -> FAIL CLOSED
        next_response_factory["fn"] = lambda _req: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "product_match": True,
                                    "edition_match": True,
                                    "platform_match": True,
                                    "region_match": True,
                                    "delivery_type": "key_25digit",
                                    "confidence": 0.72,
                                    "rejection_reason": "unclear delivery wording",
                                }
                            )
                        }
                    }
                ]
            },
        )
        low_conf = await clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("40.00"),
            listing=PlatiRawListing(
                product_id=103,
                title="Elden Ring Xbox Digital",  # no 'key'/'code', not in facet -> ambiguous
                price_usd=Decimal("28.00"),
                from_xbox_code_facet=False,
            ),
        )
        assert low_conf.passed is False
        assert low_conf.layer_failed == "layer4_llm_fail_closed"
        assert low_conf.llm_invoked is True
        assert len(llm_calls) == 2

        # 4. Invalid Pydantic schema from LLM -> FAIL CLOSED
        next_response_factory["fn"] = lambda _req: httpx.Response(
            200,
            json={
                "choices": [
                    {"message": {"content": '{"delivery_type": "invalid_type", "confidence": 0.99}'}}
                ]
            },
        )
        bad_schema = await clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("40.00"),
            listing=PlatiRawListing(
                product_id=104,
                title="Elden Ring Xbox Digital",
                price_usd=Decimal("28.00"),
                from_xbox_code_facet=False,
            ),
        )
        assert bad_schema.passed is False
        assert bad_schema.layer_failed == "layer4_llm_fail_closed"

        # 5. HTTP 500 error from Groq -> FAIL CLOSED
        next_response_factory["fn"] = lambda _req: httpx.Response(500, text="Server error")
        http_err = await clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("40.00"),
            listing=PlatiRawListing(
                product_id=105,
                title="Elden Ring Xbox Digital",
                price_usd=Decimal("28.00"),
                from_xbox_code_facet=False,
            ),
        )
        assert http_err.passed is False
        assert http_err.layer_failed == "layer4_llm_fail_closed"

        # 6. Missing API key -> FAIL CLOSED without making HTTP request
        monkeypatch.setattr(settings, "LLM_API_KEY", "")
        no_key_clf = FourLayerClassifier(
            llm_client=GroqClassifierClient(client, api_key=""),
            use_llm=True,
        )
        calls_before = len(llm_calls)
        no_key_v = await no_key_clf.classify_listing(
            xbox_title="Elden Ring",
            target_edition="Standard",
            xbox_us_effective_price=Decimal("40.00"),
            listing=PlatiRawListing(
                product_id=106,
                title="Elden Ring Xbox Digital",
                price_usd=Decimal("28.00"),
                from_xbox_code_facet=False,
            ),
        )
        assert no_key_v.passed is False
        assert no_key_v.layer_failed == "layer4_llm_fail_closed"
        assert len(llm_calls) == calls_before


# ------------------------------------------------------------------ #
#  4. Tiered Profit Gate + Hard Gates (incl. Active/Ignored Skip)      #
# ------------------------------------------------------------------ #


async def test_tiered_profit_gate_and_hard_gates(db_setup, wf_settings):
    # Pure Tiered Profit Gate assertions (balanced vs rotation):
    # 1) Tier A (<$30 + active demand): $25 with $1.55 passes balanced ($1.50) & $1.30 passes rotation ($1.25)
    ok1, tier1, min1 = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("25.00"),
        expected_net_profit_usd=Decimal("1.55"),
        is_high_velocity=True,
        mode="balanced",
    )
    assert ok1 is True and tier1 == "tier_a_under_30" and min1 == Decimal("1.50")

    ok1_rot, tier1_rot, min1_rot = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("25.00"),
        expected_net_profit_usd=Decimal("1.30"),
        is_high_velocity=True,
        mode="rotation",
    )
    assert ok1_rot is True and tier1_rot == "tier_a_under_30" and min1_rot == Decimal("1.25")

    # 2) Tier B ($30-$50 + active demand): $35 requires >= $1.75 (balanced) or >= $1.50 (rotation)
    ok_b_fail, tier_b, min_b = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("35.00"),
        expected_net_profit_usd=Decimal("1.60"),
        is_high_velocity=True,
        mode="balanced",
    )
    assert ok_b_fail is False and tier_b == "tier_b_30_to_50" and min_b == Decimal("1.75")
    ok_b_rot, _, min_b_rot = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("35.00"),
        expected_net_profit_usd=Decimal("1.60"),
        is_high_velocity=True,
        mode="rotation",
    )
    assert ok_b_rot is True and min_b_rot == Decimal("1.50")

    # 3) $25 unproven slow game with $2.10 profit -> FAILS Tier C ($3.50)
    ok2, tier2, min2 = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("25.00"),
        expected_net_profit_usd=Decimal("2.10"),
        is_high_velocity=False,
        mode="balanced",
    )
    assert ok2 is False and tier2 == "tier_c_standard" and min2 == Decimal("3.50")

    # 4) $65 high-velocity game with $3.10 profit -> FAILS balanced ($3.50) but PASSES rotation ($3.00)
    ok3, tier3, min3 = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("65.00"),
        expected_net_profit_usd=Decimal("3.10"),
        is_high_velocity=True,
        mode="balanced",
    )
    assert ok3 is False and tier3 == "tier_c_standard" and min3 == Decimal("3.50")

    ok4, tier4, min4 = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("65.00"),
        expected_net_profit_usd=Decimal("3.10"),
        is_high_velocity=True,
        mode="rotation",
    )
    assert ok4 is True and tier4 == "tier_c_standard" and min4 == Decimal("3.00")

    # Full Engine integration test with DB accounts, active listing, ignored opp, and tiered gate
    now_utc = datetime(2026, 12, 6, 18, 0, 0, tzinfo=timezone.utc)
    fernet_key = Fernet.generate_key()
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="wf@outlook.com",
                encrypted_password=encrypt("Pw!1", fernet_key),
                encrypted_totp_secret=encrypt('{"type":"manual"}', fernet_key),
                proxy_url="direct://wf@outlook.com",
                balance_usd=500.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NACTLIST001",
                    title="Already Listed Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NIGNOPP0002",
                    title="Ignored Opportunity Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
            ]
        )
        await session.flush()
        session.add(
            DigisellerListing(
                digiseller_product_id=777001,
                xbox_product_id="9NACTLIST001",
                current_price_usd=28.00,
                is_active=True,
            )
        )
        session.add(
            MarketOpportunity(
                xbox_product_id="9NIGNOPP0002",
                lowest_plati_key_price_usd=29.00,
                competitor_product_id="900001",
                competitor_sales_count=20,
                suggested_sell_price_usd=28.95,
                expected_net_profit_usd=5.00,
                effective_funding_rate=0.85,
                status=OpportunityStatus.ignored_until.value,
                ignored_until=now_utc + timedelta(days=5),
            )
        )

    # Mock reviews endpoint so fast under-$50 game has 4 reviews in 7d, slow under-$50 game has 1
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "api.digiseller.ru/api/reviews" in url:
            pid = int(request.url.params.get("product_id", "0"))
            if pid == 300001:  # High velocity under-$50 winner
                revs = [
                    {"id": i, "dateUtc": "05.12.2026 12:00:00", "type": "good"}
                    for i in range(4)
                ]
            elif pid == 300002:  # Slow under-$50 loser (0 reviews & <25 sales)
                revs = []
            else:  # High velocity $65 game
                revs = [
                    {"id": i, "dateUtc": "05.12.2026 12:00:00", "type": "good"}
                    for i in range(5)
                ]
            return httpx.Response(200, json={"retval": 0, "review": revs})
        return httpx.Response(404, json={})

    # Setup 4 test clusters:
    # - 9NFASTLOW003: Xbox cost $25.47 -> *0.85 = $21.65; comp $25.05 -> sell $25.00;
    #   profit = 25.00 - 21.65 - 1.25 = $2.10! High velocity (4 reviews >= 3) -> PASS!
    # - 9NSLOWLOW004: identical financials ($2.10 profit) but slow (1 review < 3) -> FAIL!
    # - 9NHIGH650005: Xbox cost $70.00 -> *0.85 = $59.50; comp $65.32 -> sell $65.27;
    #   profit = 65.27 - 59.50 - 3.26 = $2.51! High velocity (5 reviews) but >=$50 -> FAIL!
    # - 9NACTLIST001 & 9NIGNOPP0002 -> skipped by Gate 5
    clusters = [
        DiscoveredCandidateCluster(
            cluster_key="fast low::standard",
            canonical_title="Fast Low Ticket Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NFASTLOW003",
                title="Fast Low Ticket Game",
                edition="Standard",
                us_list_price_usd=Decimal("49.99"),
                us_sale_price_usd=Decimal("25.47"),
                is_on_sale=True,
                sale_end_at=now_utc + timedelta(days=5),
            ),
            id_cb=501,
            id_cs=[601],
            competitor_listings=[
                PlatiRawListing(
                    product_id=300001,
                    title="Fast Low Ticket Game Xbox Key",
                    price_usd=Decimal("25.05"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    sales_count=50,
                    from_xbox_code_facet=True,
                ),
                PlatiRawListing(
                    product_id=300099,
                    title="Fast Low Ticket Game Trader — trading bot Xbox",
                    price_usd=Decimal("3.63"),
                    seller_id=999111,
                    seller_name="BotScammer",
                    sales_count=10,
                    from_xbox_code_facet=True,
                ),
            ],
        ),
        DiscoveredCandidateCluster(
            cluster_key="slow low::standard",
            canonical_title="Slow Low Ticket Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NSLOWLOW004",
                title="Slow Low Ticket Game",
                edition="Standard",
                us_list_price_usd=Decimal("49.99"),
                us_sale_price_usd=Decimal("25.47"),
                is_on_sale=True,
                sale_end_at=now_utc + timedelta(days=5),
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=300002,
                    title="Slow Low Ticket Game Xbox Key",
                    price_usd=Decimal("25.05"),
                    seller_id=322612,
                    seller_name="NeMeNi",
                    sales_count=5,
                    from_xbox_code_facet=True,
                )
            ],
        ),
        DiscoveredCandidateCluster(
            cluster_key="high ticket 65::standard",
            canonical_title="High Ticket 65 Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NHIGH650005",
                title="High Ticket 65 Game",
                edition="Standard",
                us_list_price_usd=Decimal("70.00"),
                is_on_sale=False,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=300003,
                    title="High Ticket 65 Game Xbox Key",
                    price_usd=Decimal("65.32"),
                    seller_id=479276,
                    seller_name="GamesSales",
                    sales_count=120,
                    from_xbox_code_facet=True,
                )
            ],
        ),
        DiscoveredCandidateCluster(
            cluster_key="already listed::standard",
            canonical_title="Already Listed Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NACTLIST001",
                title="Already Listed Game",
                us_list_price_usd=Decimal("59.99"),
                us_sale_price_usd=Decimal("20.00"),
                is_on_sale=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=300004,
                    title="Already Listed Game Xbox Key",
                    price_usd=Decimal("30.00"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    from_xbox_code_facet=True,
                )
            ],
        ),
        DiscoveredCandidateCluster(
            cluster_key="ignored opp::standard",
            canonical_title="Ignored Opportunity Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NIGNOPP0002",
                title="Ignored Opportunity Game",
                us_list_price_usd=Decimal("59.99"),
                us_sale_price_usd=Decimal("20.00"),
                is_on_sale=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=300005,
                    title="Ignored Opportunity Game Xbox Key",
                    price_usd=Decimal("30.00"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    from_xbox_code_facet=True,
                )
            ],
        ),
    ]

    mock_discovery = MagicMock(spec=PlatiFirstDiscovery)
    mock_discovery.discover_candidates = AsyncMock(return_value=(clusters, {}))
    # Ensure DiscoveryStats is accepted
    from src.modules.winner_finder.schemas import DiscoveryStats

    mock_discovery.discover_candidates = AsyncMock(return_value=(clusters, DiscoveryStats()))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        wf_engine = WinnerFinderEngine(
            client,
            discovery=mock_discovery,
            use_llm=False,
        )
        async with db_setup() as session:
            report = await wf_engine.run(session, max_candidates=10, now=now_utc)

    assert len(report.winners) == 1
    winner = report.winners[0]
    assert winner.xbox_game.product_id == "9NFASTLOW003"
    assert winner.profit_tier == "tier_a_under_30"
    assert winner.expected_net_profit_usd == calculate_net_profit(
        sell_price_usd=Decimal("25.00"),
        xbox_us_price_usd=Decimal("25.47"),
        funding_rate=Decimal("0.85"),
        total_fee_pct=Decimal("0.05"),
    )
    assert winner.expected_net_profit_usd == Decimal("2.10")
    assert winner.excluded_competitor_pids == [300099]
    assert winner.opportunity_id is not None

    rejected_by_pid = {r.xbox_game.product_id: r for r in report.rejected_candidates}
    assert "gate3_unproven_demand" in (
        rejected_by_pid["9NSLOWLOW004"].gate_failure_reason or ""
    )
    assert "gate4_profit_below_tier_c_standard" in (
        rejected_by_pid["9NHIGH650005"].gate_failure_reason or ""
    )
    assert (
        rejected_by_pid["9NACTLIST001"].gate_failure_reason
        == "gate5_already_listed_in_digiseller"
    )
    assert (
        rejected_by_pid["9NIGNOPP0002"].gate_failure_reason
        == "gate5_ignored_or_already_approved_or_published"
    )

    # Verify DB MarketOpportunity + PLATI_COMP_CACHE (with excluded_pids) + CompetitorPriceHistory
    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, winner.opportunity_id)
        assert opp is not None
        assert opp.status == OpportunityStatus.pending_approval.value

        cache_row = await session.get(SystemSetting, "PLATI_COMP_CACHE:9NFASTLOW003")
        assert cache_row is not None
        cache_json = json.loads(cache_row.value)
        assert cache_json["id_cb"] == 501
        assert cache_json["id_cs"] == [601]
        assert cache_json["competitor_pids"] == [300001]
        assert cache_json["excluded_pids"] == [300099]


# ------------------------------------------------------------------ #
#  5. CompetitorPriceHistory + sales_delta_24h + EvidenceCard + CLI    #
# ------------------------------------------------------------------ #


async def test_history_sales_delta_24h_evidence_card_and_cli_banner(db_setup, wf_settings):
    t0 = datetime(2026, 12, 5, 18, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=12)

    snap_t0 = [
        CompetitorSnapshotInput(
            xbox_product_id="9NDELTA00001",
            plati_product_id=501001,
            seller_id=278387,
            seller_name="LMAO_94",
            title="Delta Game Xbox Key",
            edition="Standard",
            delivery_type="key_25digit",
            price_usd=Decimal("32.00"),
            sales_count=100,
            sales_hidden=False,
            recent_reviews_7d=2,
            in_stock=True,
            category_facet_id=7704,
        ),
        CompetitorSnapshotInput(
            xbox_product_id="9NDELTA00001",
            plati_product_id=501002,
            seller_id=339010,
            seller_name="ossis",
            title="Delta Game Xbox Key",
            edition="Standard",
            delivery_type="key_25digit",
            price_usd=Decimal("33.00"),
            sales_count=-1,  # hidden sales -> clamped >= 0 with sales_hidden=True
            sales_hidden=True,
            recent_reviews_7d=0,
            in_stock=True,
            category_facet_id=7704,
        ),
    ]

    async with db_setup() as session:
        # First snapshot: no prior history -> sales_delta_24h is None ("First snapshot")
        d0 = await compute_historical_demand_metrics(
            session,
            xbox_product_id="9NDELTA00001",
            verified_snapshots=snap_t0,
            per_product_reviews_7d={501001: 2, 501002: 0},
            per_product_latest_review_at={501001: t0 - timedelta(hours=2)},
            now=t0,
        )
        assert d0.sales_delta_24h is None
        rows_0 = await record_competitor_snapshots(session, snap_t0, observed_at=t0)
        assert len(rows_0) == 2
        assert rows_0[1].sales_count == 0
        assert rows_0[1].sales_hidden is True

    # Second run 12h later: non-hidden LMAO_94 jumped from 100 -> 104 (+4)
    snap_t1 = [
        CompetitorSnapshotInput(
            xbox_product_id="9NDELTA00001",
            plati_product_id=501001,
            seller_id=278387,
            seller_name="LMAO_94",
            title="Delta Game Xbox Key",
            edition="Standard",
            delivery_type="key_25digit",
            price_usd=Decimal("31.50"),
            sales_count=104,
            sales_hidden=False,
            recent_reviews_7d=4,
            in_stock=True,
            category_facet_id=7704,
        ),
        CompetitorSnapshotInput(
            xbox_product_id="9NDELTA00001",
            plati_product_id=501002,
            seller_id=339010,
            seller_name="ossis",
            title="Delta Game Xbox Key",
            edition="Standard",
            delivery_type="key_25digit",
            price_usd=Decimal("32.50"),
            sales_count=0,
            sales_hidden=True,
            recent_reviews_7d=0,
            in_stock=True,
            category_facet_id=7704,
        ),
    ]

    async with db_setup() as session:
        d1 = await compute_historical_demand_metrics(
            session,
            xbox_product_id="9NDELTA00001",
            verified_snapshots=snap_t1,
            per_product_reviews_7d={501001: 4, 501002: 0},
            per_product_latest_review_at={501001: t1 - timedelta(hours=1)},
            now=t1,
        )
        assert d1.sales_delta_24h == 4
        assert d1.price_7d_min == Decimal("31.50")
        assert d1.price_7d_max == Decimal("33.00")
        assert d1.price_stability_score > 0.90
        assert d1.is_high_velocity is True

    # Test fetch_product_reviews_7d parsing DD.MM.YYYY HH:MM:SS dateUtc & requiring seller_id
    def rev_handler(request: httpx.Request) -> httpx.Response:
        if "seller_id" not in request.url.params:
            return httpx.Response(200, json={"retval": -1})
        return httpx.Response(
            200,
            json={
                "retval": 0,
                "review": [
                    {"id": 1, "dateUtc": "06.12.2026 04:00:00", "type": "good"},
                    {"id": 2, "dateUtc": "02.12.2026 10:00:00", "type": "good"},
                    {"id": 3, "dateUtc": "20.11.2026 10:00:00", "type": "good"},  # > 7d old
                ],
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(rev_handler)) as rev_client:
        cnt_7d, latest_dt = await fetch_product_reviews_7d(
            rev_client,
            product_id=501001,
            seller_id=278387,
            now=t1,
        )
        assert cnt_7d == 2
        assert latest_dt == datetime(2026, 12, 6, 4, 0, 0, tzinfo=timezone.utc)

    # Test EvidenceCard formatting + inline keyboard reuse
    from src.core.schemas import CompetitorListing
    from src.modules.winner_finder.schemas import ClassificationVerdict, WinnerCandidateEvaluation

    winner = WinnerCandidateEvaluation(
        xbox_game=XboxGameData(
            product_id="9NDELTA00001",
            title="Delta Game",
            edition="Standard",
            us_list_price_usd=Decimal("49.99"),
            us_sale_price_usd=Decimal("24.99"),
            is_on_sale=True,
            sale_end_at=t1 + timedelta(days=4),
        ),
        xbox_cost_usd=Decimal("24.99"),
        effective_funding_rate=Decimal("0.85"),
        suggested_sell_price_usd=Decimal("31.45"),
        expected_net_profit_usd=Decimal("8.64"),
        roi_pct=Decimal("40.68"),
        profit_tier="high_velocity_under_50",
        is_eligible=True,
        rank_score=84.5,
        verified_competitors=[
            CompetitorListing(
                product_id=501001,
                title="Delta Game Xbox Key",
                price_usd=Decimal("31.50"),
                sales_count=104,
                seller_name="LMAO_94",
                seller_id=278387,
            )
        ],
        rejected_verdicts=[
            ClassificationVerdict(
                product_id=501099,
                title="Delta Game Trader — trading bot",
                price_usd=Decimal("3.63"),
                passed=False,
                delivery_type="service_or_bot",
                rejection_reason="service_or_trading_bot",
            ),
            ClassificationVerdict(
                product_id=501098,
                title="Delta Game Account",
                price_usd=Decimal("5.40"),
                passed=False,
                delivery_type="account",
                rejection_reason="account_or_shared_delivery",
            ),
        ],
        demand=d1,
        opportunity_id=42,
    )

    card = format_evidence_card(winner, now=t1)
    assert "Delta Game" in card
    assert "9NDELTA00001" in card
    assert "<$50 High-Velocity >=$1.75" in card
    assert "+4 sales in 24h" in card
    assert "LMAO_94" in card
    assert "1 trading bot ($3.63)" in card
    assert "1 account ($5.40)" in card
    assert "لماذا هذه فرصة حقيقية؟" in card
    assert "https://www.xbox.com/en-US/games/store/-/9NDELTA00001" in card
    assert "https://plati.market/itm/501001" in card

    # Also verify "First snapshot" rendering when sales_delta_24h is None
    first_card = format_evidence_card(
        winner.model_copy(update={"demand": d0}),
        now=t0,
    )
    assert "First snapshot" in first_card

    # Verify Telegram EvidenceCard reuses existing deal_cards inline keyboard
    bot = RecordingBot()
    await send_evidence_card(bot, winner, chat_id=ADMIN_ID, now=t1)
    assert len(bot.sent) == 1
    sent_chat_id, _, markup = bot.sent[0]
    assert sent_chat_id == ADMIN_ID
    assert markup is not None
    cb_data = [btn.callback_data for row in markup.inline_keyboard for btn in row]
    assert cb_data == ["quick_pub:42", "preview:42", "edit_price:42", "ignore7d:42", "reject:42"]

    # Verify SQLite warning banner helper does not crash and prints clear warning
    assert print_sqlite_warning_if_needed("sqlite+aiosqlite:///./plati_arbitrage.db") is True
    assert print_sqlite_warning_if_needed("postgresql+asyncpg://user:pw@host:6543/db") is False


async def test_live_store_exclusion_filters_owned_games_in_winner_finder_and_scanner(
    db_setup, wf_settings, monkeypatch
):
    """
    Live seller store listings (via XML seller_goods.asp + DB DigisellerListing +
    AUTO_SYNC_IGNORED:*) exclude matching canonical (title, edition) games cleanly
    in both WinnerFinderEngine and ScannerService without false-blocking other editions.
    """
    from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
    from src.modules.market_scanner.scanner_service import ScannerService
    from src.modules.market_scanner.store_inventory import (
        load_live_store_owned_index,
        normalize_canonical_cluster_key,
    )
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from src.modules.winner_finder.discovery import PlatiFirstDiscovery
    from src.modules.winner_finder.engine import WinnerFinderEngine

    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)
    key_gta, _, ed_gta = normalize_canonical_cluster_key("GTA VI - GTA 6 Ultimate Edition XBOX KEY")
    key_gta_can, _, ed_gta_can = normalize_canonical_cluster_key("Grand Theft Auto VI Ultimate Edition")
    assert key_gta == key_gta_can
    assert ed_gta == ed_gta_can == "Ultimate"

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="wf_store@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="totp",
                proxy_url="http://127.0.0.1:8883",
                balance_usd=200.0,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        session.add(SystemSetting(key="AUTO_SYNC_IGNORED:888001", value="true"))
        await session.commit()

    xml_payload = (
        "<digiseller.response><retval>0</retval><rows>"
        "<row><id_goods>6420751</id_goods><name_goods>GTA VI - GTA 6 Ultimate Edition XBOX KEY</name_goods></row>"
        "<row><id_goods>6445070</id_goods><name_goods>Cyberpunk 2077 XBOX KEY</name_goods></row>"
        "</rows></digiseller.response>"
    )

    def store_handler(request: httpx.Request) -> httpx.Response:
        if "seller_goods.asp" in str(request.url):
            return httpx.Response(200, text=xml_payload)
        return httpx.Response(200, json={"retval": 0, "items": [], "rows": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(store_handler)) as http:
        async with db_setup() as session:
            idx = await load_live_store_owned_index(
                session, http_client=http, allow_mock_http=True
            )
        assert 6420751 in idx.owned_digiseller_pids
        assert 6445070 in idx.owned_digiseller_pids
        assert 888001 in idx.owned_digiseller_pids
        assert idx.is_game_owned(title="Grand Theft Auto VI", edition="Ultimate") is True
        assert idx.is_game_owned(title="Cyberpunk 2077", edition="Standard") is True
        # Different edition ("Ultimate" vs Standard store listing) MUST NOT be false-blocked
        assert idx.is_game_owned(title="Cyberpunk 2077: Ultimate Edition", edition="Ultimate") is False

        # Verify ScannerService excludes owned store titles (Phase 3) while keeping unowned games
        games = [
            XboxGameData(
                product_id="9NCYBERSTD01",
                title="Cyberpunk 2077",
                edition="Standard",
                us_list_price_usd=Decimal("59.99"),
                us_sale_price_usd=Decimal("24.99"),
                is_on_sale=True,
                is_giftable=True,
            ),
            XboxGameData(
                product_id="9NNEWGAME001",
                title="Brand New Winner Game",
                edition="Standard",
                us_list_price_usd=Decimal("49.99"),
                us_sale_price_usd=Decimal("19.99"),
                is_on_sale=True,
                is_giftable=True,
            ),
        ]
        mock_catalog = MagicMock(spec=XboxCatalogClient)
        mock_catalog.fetch_deals_and_top_games = AsyncMock(return_value=games)
        mock_plati = MagicMock(spec=PlatiAnalyzer)
        mock_plati._raw_http = http
        mock_plati.last_list2_failed = False
        mock_plati.find_key_competitors = AsyncMock(return_value=[])
        scanner = ScannerService(
            mock_catalog,
            mock_plati,
            fetch_live_store=True,
        )
        async with db_setup() as session:
            scan_res = await scanner.run_scan_cycle(session, force_refresh_catalog=True)
        assert scan_res.store_owned_excluded_count == 1
        assert scan_res.games_evaluated == 1

        # Verify WinnerFinderEngine marks owned cluster with gate5_already_in_live_store
        disc = MagicMock(spec=PlatiFirstDiscovery)
        from src.modules.winner_finder.schemas import DiscoveredCandidateCluster, DiscoveryStats, PlatiRawListing

        cluster_owned = DiscoveredCandidateCluster(
            cluster_key="grand theft auto vi::ultimate",
            canonical_title="Grand Theft Auto VI Ultimate Edition",
            edition="Ultimate",
            xbox_game=XboxGameData(
                product_id="9NGTA6ULT001",
                title="Grand Theft Auto VI Ultimate Edition",
                edition="Ultimate",
                us_list_price_usd=Decimal("99.99"),
                us_sale_price_usd=Decimal("99.99"),
                is_on_sale=False,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=777123,
                    title="GTA VI Ultimate Edition Xbox Key",
                    price_usd=Decimal("125.00"),
                    sales_count=40,
                    seller_id=999222,
                    seller_name="SomeSeller",
                    from_xbox_code_facet=True,
                    description="Official Xbox key 25-digit code",
                )
            ],
        )
        disc.discover_candidates = AsyncMock(return_value=([cluster_owned], DiscoveryStats()))
        wf = WinnerFinderEngine(http, discovery=disc, use_llm=False)
        async with db_setup() as session:
            report = await wf.run(session)
        assert len(report.winners) == 0
        assert len(report.rejected_candidates) == 1
        assert report.rejected_candidates[0].gate_failure_reason == "gate5_already_in_live_store"
        assert report.discovery_stats.store_owned_excluded_count >= 1


async def test_widened_discovery_6_pages_15_sellers_source_d_and_default_100(monkeypatch):
    """
    Verify widened discovery parameters:
      - settings.WINNER_DEFAULT_MAX_CANDIDATES == 150
      - Source A fetches up to 8 popular Cataloguer pages via ``sortBy=popular`` (no invalid sortBy=sales/new)
      - Source B spies up to 25 sellers and up to 250 items/seller
      - Source D integrates Xbox US Active Deals Cross-Feed (source_d_xbox_deals > 0)
    """
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from src.modules.winner_finder.discovery import PlatiFirstDiscovery

    assert settings.WINNER_DEFAULT_MAX_CANDIDATES == 150
    assert settings.WINNER_DEFAULT_MAX_ALERTS == 15
    assert settings.WINNER_CATALOGUER_PAGES == 10
    assert settings.WINNER_SELLER_SPY_LIMIT == 25
    assert settings.WINNER_SELLER_ROWS_LIMIT == 250

    seen_popular_pages: list[int] = []
    seen_invalid_sorts: list[str] = []
    seen_seller_pages: dict[str, list[int]] = {}

    def wide_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "api.digiseller.com/api/cataloguer/front/products" in url_str:
            qs = dict(request.url.params)
            pg = int(qs.get("page", "1"))
            sort_by = qs.get("sortBy")
            if sort_by in ("popular", "price-asc", "price-desc"):
                if sort_by == "popular":
                    seen_popular_pages.append(pg)
                    items = [
                        {
                            "product_id": pg * 1000 + i,
                            "name": [
                                {
                                    "locale": "en-US",
                                    "value": f"Popular Game {pg}-{i} Xbox Key",
                                }
                            ],
                            "price": 24.99,
                            "currency": "USD",
                            "month_sales": 10,
                            "total_sales": 50 - (i % 10),
                            "hide_total_sales": False,
                            "seller_id": 1000 + (pg * 3 + (i % 3)),
                            "seller_name": f"TopSeller_{pg}_{i % 3}",
                        }
                        for i in range(100 if pg < 8 else 5)
                    ]
                    return httpx.Response(200, json={"retval": 0, "content": {"items": items}})
                return httpx.Response(200, json={"retval": 0, "content": {"items": []}})
            seen_invalid_sorts.append(str(sort_by))
            return httpx.Response(400, json={"retval": -1, "retdesc": "Invalid value in field 'sortby'"})
        if "plati.market/xml/seller_goods.asp" in url_str:
            body = request.content.decode("utf-8", errors="ignore")
            return httpx.Response(
                200,
                text="<digiseller.response><retval>0</retval><rows></rows></digiseller.response>",
                headers={"Content-Type": "application/xml"},
            )
        if "api.digiseller.com/api/products/list2" in url_str:
            return httpx.Response(200, json={"retval": 0, "product": []})
        if "api.digiseller.com/api/products/" in url_str:
            return httpx.Response(200, json={"retval": 0, "product": {}})
        return httpx.Response(200, json={"retval": 0, "content": {"items": []}})

    mock_xbox = MagicMock(spec=XboxCatalogClient)
    deal_game = XboxGameData(
        product_id="9NSRCDDEAL01",
        title="Source D Deal Game",
        edition="Standard",
        us_list_price_usd=Decimal("59.99"),
        us_sale_price_usd=Decimal("19.99"),
        is_on_sale=True,
        is_giftable=True,
    )
    mock_xbox.fetch_deals_and_top_games = AsyncMock(return_value=[deal_game])
    mock_xbox.resolve_game_from_title = AsyncMock(return_value=None)
    mock_xbox.search_xbox_product_by_title = AsyncMock(return_value=None)
    mock_xbox.fetch_products_by_ids = AsyncMock(return_value=[deal_game])

    async with httpx.AsyncClient(transport=httpx.MockTransport(wide_handler)) as http:
        disc = PlatiFirstDiscovery(http, xbox_catalog=mock_xbox, max_auto_sellers=2)
        disc._resolve_cataloguer_search_with_xbox_facet = AsyncMock(  # type: ignore[method-assign]
            return_value={
                "id_cb": 55,
                "id_cs": [],
                "cataloguer_q": "Source D Deal Game",
                "facet_items": [
                    {
                        "id": 888901,
                        "name": "Source D Deal Game Xbox Key",
                        "priceUsd": 27.50,
                        "cntSell": 30,
                        "sellerId": 444555,
                        "sellerName": "FacetDealer",
                        "from_xbox_code_facet": True,
                    }
                ],
                "all_items": [],
            }
        )
        clusters, stats = await disc.discover_candidates(max_candidates=100, seed_sellers=["1460977"])

    assert seen_popular_pages == [1, 2, 3, 4, 5, 6, 7, 8]
    assert seen_invalid_sorts == []
    assert stats.source_d_xbox_deals == 1
    assert any(c.xbox_game and c.xbox_game.product_id == "9NSRCDDEAL01" for c in clusters)


async def test_winner_finder_per_candidate_error_isolation_discovery_and_evaluation(
    db_setup, wf_settings
):
    """
    Verify per-candidate error isolation in both PlatiFirstDiscovery and WinnerFinderEngine:
      1. If one candidate raises during discovery enrichment (_collect_option_c_competitors),
         it logs/counts ``skipped_errors`` while remaining candidates still complete.
      2. If one candidate raises during evaluation in WinnerFinderEngine.run(), it increments
         ``skipped_errors``, records the error message, and still returns & stages winners
         from remaining candidates.
    """
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    broken_game = XboxGameData(
        product_id="9NBROKEN0001",
        title="Broken Game",
        edition="Standard",
        us_list_price_usd=Decimal("49.99"),
        us_sale_price_usd=Decimal("20.00"),
        is_on_sale=True,
        is_giftable=True,
    )
    healthy_game = XboxGameData(
        product_id="9NHEALTHY002",
        title="Healthy Winner Game",
        edition="Standard",
        us_list_price_usd=Decimal("49.99"),
        us_sale_price_usd=Decimal("20.00"),
        is_on_sale=True,
        is_giftable=True,
    )

    def disc_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "api.digiseller.com/api/cataloguer/front/products" in url and "sortBy=popular" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "content": {
                        "items": [
                            {
                                "product_id": 700001,
                                "name": [{"locale": "en-US", "value": "Broken Game Xbox Key"}],
                                "price": 30.00,
                                "currency": "USD",
                                "month_sales": 100,
                                "total_sales": 500,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                            {
                                "product_id": 700002,
                                "name": [{"locale": "en-US", "value": "Healthy Winner Game Xbox Key"}],
                                "price": 29.50,
                                "currency": "USD",
                                "month_sales": 80,
                                "total_sales": 400,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                        ]
                    },
                },
            )
        if "api.digiseller.ru/api/reviews" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "review": [
                        {"id": i, "dateUtc": "06.12.2026 12:00:00", "type": "good"}
                        for i in range(4)
                    ],
                },
            )
        return httpx.Response(200, json={"retval": 0, "content": {"items": []}})

    mock_xbox = MagicMock(spec=XboxCatalogClient)

    async def fake_search(title: str, edition: str | None = None) -> XboxGameData | None:
        if "Broken" in title:
            return broken_game
        if "Healthy" in title:
            return healthy_game
        return None

    mock_xbox.search_xbox_product_by_title = AsyncMock(side_effect=fake_search)
    mock_xbox.fetch_products_by_ids = AsyncMock(side_effect=lambda ids: [broken_game if ids == ["9NBROKEN0001"] else healthy_game])
    mock_xbox.fetch_deals_and_top_games = AsyncMock(return_value=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(disc_handler)) as http:
        disc = PlatiFirstDiscovery(
            http,
            xbox_catalog=mock_xbox,
            popular_pages=1,
            max_auto_sellers=0,
            min_delay_s=0.0,
        )

        async def fake_collect(game: XboxGameData, *, cluster_seed_listings: Any):
            if game.product_id == "9NBROKEN0001":
                raise RuntimeError("simulated option-c enrichment failure")
            return (
                {"id_cb": 404, "id_cs": [505], "cataloguer_q": "Healthy Winner Game"},
                [
                    PlatiRawListing(
                        product_id=700002,
                        title="Healthy Winner Game Xbox Key",
                        price_usd=Decimal("29.50"),
                        seller_id=278387,
                        seller_name="LMAO_94",
                        sales_count=400,
                        from_xbox_code_facet=True,
                        description="Official 25-digit Xbox digital key",
                    )
                ],
            )

        disc._collect_option_c_competitors = AsyncMock(side_effect=fake_collect)  # type: ignore[method-assign]
        clusters, stats = await disc.discover_candidates(max_candidates=10, seed_sellers=[])

    assert stats.skipped_errors == 1
    assert len(clusters) == 1
    assert clusters[0].xbox_game is not None
    assert clusters[0].xbox_game.product_id == "9NHEALTHY002"

    # Part 2: Evaluation isolation in WinnerFinderEngine.run()
    eval_crash_cluster = DiscoveredCandidateCluster(
        cluster_key="crash eval::standard",
        canonical_title="Crash During Eval",
        edition="Standard",
        xbox_game=broken_game.model_copy(update={"product_id": "9NEVALCRASH1", "title": "Crash During Eval"}),
        competitor_listings=[],
    )
    winner_cluster = clusters[0]

    mock_disc = MagicMock(spec=PlatiFirstDiscovery)
    mock_disc.discover_candidates = AsyncMock(return_value=([eval_crash_cluster, winner_cluster], stats))

    now_utc = datetime(2026, 12, 6, 18, 0, 0, tzinfo=timezone.utc)
    async with httpx.AsyncClient(transport=httpx.MockTransport(disc_handler)) as http:
        wf_engine = WinnerFinderEngine(http, discovery=mock_disc, use_llm=False)
        orig_evaluate = wf_engine.evaluate_cluster

        async def guarded_eval(cluster: DiscoveredCandidateCluster, **kwargs: Any):
            if cluster.xbox_game and cluster.xbox_game.product_id == "9NEVALCRASH1":
                raise RuntimeError("simulated evaluation failure")
            return await orig_evaluate(cluster, **kwargs)

        wf_engine.evaluate_cluster = AsyncMock(side_effect=guarded_eval)  # type: ignore[method-assign]

        async with db_setup() as session:
            report = await wf_engine.run(session, max_candidates=10, now=now_utc)

    assert len(report.winners) == 1
    assert report.winners[0].xbox_game.product_id == "9NHEALTHY002"
    assert report.winners[0].opportunity_id is not None
    assert report.skipped_errors == 2  # 1 from discovery_stats + 1 from evaluation
    assert len(report.errors) == 1
    assert "Crash During Eval" in report.errors[0]

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, report.winners[0].opportunity_id)
        assert opp is not None
        assert opp.status == OpportunityStatus.pending_approval.value


async def test_winner_finder_progress_cb_emits_live_stages_and_cli_flushes(
    db_setup, wf_settings, capsys
):
    """
    Verify ``progress_cb`` emits all 4 live pipeline stages across
    ``WinnerFinderEngine.run()`` and ``PlatiFirstDiscovery.discover_candidates()``,
    and that ``scripts.run_winner_finder._cli_progress`` prints immediately.
    """
    from scripts.run_winner_finder import _cli_progress
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    async with db_setup() as session:
        session.add(
            XboxGame(
                product_id="9NOWNEDSTORE1",
                title="Owned Store Game",
                edition="Standard",
                us_list_price_usd=49.99,
            )
        )
        await session.flush()
        session.add(
            DigisellerListing(
                digiseller_product_id=880001,
                xbox_product_id="9NOWNEDSTORE1",
                current_price_usd=29.00,
                is_active=True,
            )
        )

    winner_game = XboxGameData(
        product_id="9NPROGWIN001",
        title="Winner Quest",
        edition="Standard",
        us_list_price_usd=Decimal("49.99"),
        us_sale_price_usd=Decimal("20.00"),
        is_on_sale=True,
        is_giftable=True,
    )
    skip_game = XboxGameData(
        product_id="9NPROGSKIP02",
        title="Low Profit Quest",
        edition="Standard",
        us_list_price_usd=Decimal("49.99"),
        us_sale_price_usd=Decimal("26.00"),
        is_on_sale=True,
        is_giftable=True,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "api.digiseller.com/api/cataloguer/front/products" in url and "sortBy=popular" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "content": {
                        "items": [
                            {
                                "product_id": 810001,
                                "name": [{"locale": "en-US", "value": "Winner Quest Xbox Key"}],
                                "price": 29.00,
                                "currency": "USD",
                                "month_sales": 90,
                                "total_sales": 300,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                            {
                                "product_id": 810002,
                                "name": [{"locale": "en-US", "value": "Low Profit Quest Xbox Key"}],
                                "price": 24.00,
                                "currency": "USD",
                                "month_sales": 40,
                                "total_sales": 100,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                        ]
                    },
                },
            )
        if "api.digiseller.ru/api/reviews" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "review": [
                        {"id": i, "dateUtc": "06.12.2026 12:00:00", "type": "good"}
                        for i in range(4)
                    ],
                },
            )
        return httpx.Response(200, json={"retval": 0, "content": {"items": []}})

    mock_xbox = MagicMock(spec=XboxCatalogClient)
    mock_xbox.search_xbox_product_by_title = AsyncMock(
        side_effect=lambda title, edition=None: winner_game if "Winner Quest" in title else skip_game
    )
    mock_xbox.fetch_products_by_ids = AsyncMock(
        side_effect=lambda ids: [winner_game if ids == ["9NPROGWIN001"] else skip_game]
    )
    mock_xbox.fetch_deals_and_top_games = AsyncMock(return_value=[])

    progress_lines: list[str] = []
    now_utc = datetime(2026, 12, 6, 18, 0, 0, tzinfo=timezone.utc)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        disc = PlatiFirstDiscovery(
            http,
            xbox_catalog=mock_xbox,
            popular_pages=1,
            max_auto_sellers=0,
            min_delay_s=0.0,
        )

        async def fake_collect(game: XboxGameData, *, cluster_seed_listings: Any):
            if game.product_id == "9NPROGWIN001":
                return (
                    {"id_cb": 111, "id_cs": [222], "cataloguer_q": "Winner Quest"},
                    [
                        PlatiRawListing(
                            product_id=810001,
                            title="Winner Quest Xbox Key",
                            price_usd=Decimal("29.00"),
                            seller_id=278387,
                            seller_name="LMAO_94",
                            sales_count=300,
                            from_xbox_code_facet=True,
                            description="Official 25-digit Xbox key",
                        ),
                        PlatiRawListing(
                            product_id=810099,
                            title="Winner Quest Trader — trading bot Xbox",
                            price_usd=Decimal("3.50"),
                            seller_id=999000,
                            seller_name="BotSeller",
                            sales_count=10,
                            from_xbox_code_facet=True,
                        ),
                    ],
                )
            return (
                {"id_cb": 112, "id_cs": [223], "cataloguer_q": "Low Profit Quest"},
                [
                    PlatiRawListing(
                        product_id=810002,
                        title="Low Profit Quest Xbox Key",
                        price_usd=Decimal("24.00"),
                        seller_id=278387,
                        seller_name="LMAO_94",
                        sales_count=100,
                        from_xbox_code_facet=True,
                        description="Official 25-digit Xbox key",
                    )
                ],
            )

        disc._collect_option_c_competitors = AsyncMock(side_effect=fake_collect)  # type: ignore[method-assign]
        wf_engine = WinnerFinderEngine(http, discovery=disc, use_llm=False)

        async with db_setup() as session:
            report = await wf_engine.run(
                session,
                max_candidates=10,
                fetch_live_store=False,
                now=now_utc,
                progress_cb=progress_lines.append,
            )

    assert len(report.winners) == 1
    assert any(
        line.startswith("[1/4] Fetching own live store listings to exclude... -> 1 owned titles excluded")
        for line in progress_lines
    )
    assert any(
        line.startswith("[2/4] Discovering candidates (Cataloguer + Seller Spy + Xbox Deals)... -> 2 unique clusters")
        for line in progress_lines
    )
    assert any("[2/4] Enriching [" in line for line in progress_lines)
    assert any(
        "[3/4] Checking [" in line and "Winner Quest (Standard) ... WINNER! (+$" in line
        for line in progress_lines
    )
    assert any(
        "[3/4] Checking [" in line and "Low Profit Quest (Standard) ... skip (" in line
        for line in progress_lines
    )
    assert any(
        line.startswith("[4/4] Completed in ")
        and "Winners: 1" in line
        and "Anomalies filtered: 1" in line
        and "Groq calls: 0" in line
        for line in progress_lines
    )

    _cli_progress("[1/4] CLI flush test")
    assert "[1/4] CLI flush test" in capsys.readouterr().out


@pytest.mark.asyncio
async def test_full_price_evergreen_preorder_passes_at_070_rate(db_setup, monkeypatch):
    """
    Verify a non-discounted Full-Price / Pre-Order Xbox US game from fetch_expanded_catalog()
    is NOT skipped by PlatiFirstDiscovery and passes WinnerFinderEngine at 0.70 funding rate.
    """
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "MIN_NET_PROFIT_USD", 3.50)

    preorder_game = XboxGameData(
        product_id="9NPREAAA0001",
        title="Evergreen Preorder Quest",
        edition="Standard",
        us_list_price_usd=Decimal("59.99"),
        us_sale_price_usd=None,
        is_on_sale=False,
        is_giftable=True,
    )
    now_utc = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="rate070@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=100.00,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        await session.commit()

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "api.digiseller.com/api/cataloguer/front/products" in url:
            return httpx.Response(200, json={"retval": 0, "content": {"items": []}})
        if "plati.market/xml/seller_goods.asp" in url:
            return httpx.Response(200, text="<rows/>")
        if "api.digiseller.ru/api/reviews" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "review": [{"id": 1, "dateUtc": "10.12.2026 09:00:00", "type": "good"}],
                },
            )
        return httpx.Response(200, json={})

    mock_xbox = MagicMock(spec=XboxCatalogClient)
    mock_xbox.fetch_expanded_catalog = AsyncMock(return_value=[preorder_game])
    mock_xbox.fetch_deals_and_top_games = AsyncMock(return_value=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        disc = PlatiFirstDiscovery(
            http,
            xbox_catalog=mock_xbox,
            popular_pages=1,
            max_auto_sellers=0,
            min_delay_s=0.0,
        )
        disc._collect_option_c_competitors = AsyncMock(  # type: ignore[method-assign]
            return_value=(
                {"id_cb": 500, "id_cs": [600], "cataloguer_q": "Evergreen Preorder Quest"},
                [
                    PlatiRawListing(
                        product_id=910001,
                        title="Evergreen Preorder Quest Xbox Key 25 digit",
                        price_usd=Decimal("50.00"),
                        seller_id=278387,
                        seller_name="LMAO_94",
                        sales_count=40,
                        from_xbox_code_facet=True,
                        description="Official 25-digit Xbox key",
                    )
                ],
            )
        )
        wf_engine = WinnerFinderEngine(http, discovery=disc, use_llm=False)
        async with db_setup() as session:
            report = await wf_engine.run(
                session,
                max_candidates=10,
                fetch_live_store=False,
                now=now_utc,
            )

    assert report.discovery_stats.source_d_xbox_expanded == 1
    assert len(report.winners) == 1
    w = report.winners[0]
    assert w.xbox_game.product_id == "9NPREAAA0001"
    assert w.xbox_game.is_on_sale is False
    # At 0.70 rate: cost $59.99 * 0.70 = $41.993; sell $49.95 * 0.95 = $47.4525 -> +$5.46 profit
    assert w.expected_net_profit_usd == Decimal("5.46")
    assert w.score_breakdown["evergreen_bonus"] == 8.0


@pytest.mark.asyncio
async def test_relaxed_demand_rotation_mode_edition_expansion_and_near_miss_table(
    db_setup, monkeypatch
):
    """
    Verify:
      1. `reviews_7d == 1` OR `cumulative_top3_sales >= 25` sets `is_high_velocity=True`.
      2. `--mode balanced` vs `--mode rotation` unlocks borderline Tier A ($1.25-$1.49)
         and Tier B ($1.50-$1.74) rotation candidates.
      3. `cost > max_account_balance` rejects unaffordable winners while keeping financials
         for Top-10 Near-Miss ranking.
      4. `PlatiFirstDiscovery` expands Deluxe edition when surfaced in Plati titles.
      5. `format_cli_report_summary` renders Top-10 Near-Miss Diagnostic Summary cleanly.
    """
    from scripts.run_winner_finder import format_cli_report_summary
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from src.modules.winner_finder.demand import (
        CompetitorSnapshotInput,
        compute_historical_demand_metrics,
    )
    from src.modules.winner_finder.schemas import DiscoveryStats

    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    # 1. Relaxed demand: 1 review OR >=25 cumulative top3 sales -> high velocity
    async with db_setup() as s:
        dm_one_rev = await compute_historical_demand_metrics(
            s,
            xbox_product_id="9NREVTEST001",
            verified_snapshots=[
                CompetitorSnapshotInput(
                    xbox_product_id="9NREVTEST001",
                    plati_product_id=920001,
                    seller_id=278387,
                    seller_name="LMAO_94",
                    title="One Review Game Xbox Key",
                    edition="Standard",
                    delivery_type="key_25digit",
                    price_usd=Decimal("25.00"),
                    sales_count=5,
                    sales_hidden=False,
                    recent_reviews_7d=1,
                    in_stock=True,
                    category_facet_id=None,
                )
            ],
            per_product_reviews_7d={920001: 1},
            per_product_latest_review_at={},
        )
        assert dm_one_rev.is_high_velocity is True

        dm_25_sales = await compute_historical_demand_metrics(
            s,
            xbox_product_id="9NSALESTEST2",
            verified_snapshots=[
                CompetitorSnapshotInput(
                    xbox_product_id="9NSALESTEST2",
                    plati_product_id=920002,
                    seller_id=278387,
                    seller_name="LMAO_94",
                    title="Steady 25 Sales Game Xbox Key",
                    edition="Standard",
                    delivery_type="key_25digit",
                    price_usd=Decimal("25.00"),
                    sales_count=25,
                    sales_hidden=False,
                    recent_reviews_7d=0,
                    in_stock=True,
                    category_facet_id=None,
                )
            ],
            per_product_reviews_7d={920002: 0},
            per_product_latest_review_at={},
        )
        assert dm_25_sales.is_high_velocity is True

    # 2. Edition expansion test in PlatiFirstDiscovery
    base_game = XboxGameData(
        product_id="9NBASEGAME01",
        title="Dragon Quest IX",
        edition="Standard",
        us_list_price_usd=Decimal("39.99"),
        is_on_sale=False,
        is_giftable=True,
    )
    deluxe_game = XboxGameData(
        product_id="9NDLXGAME002",
        title="Dragon Quest IX - Deluxe Edition",
        edition="Deluxe",
        us_list_price_usd=Decimal("49.99"),
        is_on_sale=False,
        is_giftable=True,
    )

    def disc_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "api.digiseller.com/api/cataloguer/front/products" in url and "sortBy=popular" in url:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "content": {
                        "items": [
                            {
                                "product_id": 930001,
                                "name": [{"locale": "en-US", "value": "Dragon Quest IX Xbox Key"}],
                                "price": 32.00,
                                "currency": "USD",
                                "month_sales": 10,
                                "total_sales": 30,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                            {
                                "product_id": 930002,
                                "name": [{"locale": "en-US", "value": "Dragon Quest IX Deluxe Edition Xbox Key"}],
                                "price": 45.00,
                                "currency": "USD",
                                "month_sales": 5,
                                "total_sales": 25,
                                "seller_id": 278387,
                                "seller_name": "LMAO_94",
                            },
                        ]
                    },
                },
            )
        return httpx.Response(200, json={"retval": 0, "content": {"items": []}})

    mock_xbox = MagicMock(spec=XboxCatalogClient)

    async def fake_search(title: str, edition=None):
        if edition == "Deluxe":
            return deluxe_game
        return base_game

    mock_xbox.search_xbox_product_by_title = AsyncMock(side_effect=fake_search)
    mock_xbox.fetch_products_by_ids = AsyncMock(
        side_effect=lambda ids: [deluxe_game] if ids == ["9NDLXGAME002"] else [base_game]
    )
    mock_xbox.fetch_expanded_catalog = AsyncMock(return_value=[])
    mock_xbox.fetch_deals_and_top_games = AsyncMock(return_value=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(disc_handler)) as http:
        disc = PlatiFirstDiscovery(
            http,
            xbox_catalog=mock_xbox,
            popular_pages=1,
            max_auto_sellers=0,
            min_delay_s=0.0,
        )
        disc._collect_option_c_competitors = AsyncMock(  # type: ignore[method-assign]
            side_effect=lambda game, cluster_seed_listings: (
                {"id_cb": 1, "id_cs": [], "cataloguer_q": game.title, "surfaced_editions": ["Deluxe"]},
                [],
            )
        )
        matched_clusters, disc_stats = await disc.discover_candidates(
            max_candidates=5,
            owned_store_title_keys=set(),
        )
    assert disc_stats.edition_expansions >= 1
    assert any(c.xbox_game and c.xbox_game.product_id == "9NDLXGAME002" for c in matched_clusters)

    # 3. Balanced vs Rotation mode + cost > max_account_balance + Top-10 Near-Miss Summary
    now_utc = datetime(2026, 12, 10, 14, 0, 0, tzinfo=timezone.utc)
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="smallbal@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=35.00,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        await session.commit()

    rot_clusters = [
        # Tier A ($20 sell vs $18 cost @ 0.70 = $12.60; sell $14.75 -> net $1.41): fails balanced ($1.50), passes rotation ($1.25)
        DiscoveredCandidateCluster(
            cluster_key="tier a rot::standard",
            canonical_title="Tier A Rotation Title",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NROTA000001",
                title="Tier A Rotation Title",
                edition="Standard",
                us_list_price_usd=Decimal("32.00"),
                is_on_sale=False,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=940001,
                    title="Tier A Rotation Title Xbox Key",
                    price_usd=Decimal("25.11"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    sales_count=30,
                    from_xbox_code_facet=True,
                )
            ],
        ),
        # Cost $40 > max balance $35 even though profit is +$5 -> rejected as cost > max_account_balance
        DiscoveredCandidateCluster(
            cluster_key="over bal::standard",
            canonical_title="Over Balance Title",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NOVERBAL002",
                title="Over Balance Title",
                edition="Standard",
                us_list_price_usd=Decimal("40.00"),
                is_on_sale=False,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=940002,
                    title="Over Balance Title Xbox Key",
                    price_usd=Decimal("36.00"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    sales_count=40,
                    from_xbox_code_facet=True,
                )
            ],
        ),
        # No verified 25-digit competitor (account only) -> near miss reason
        DiscoveredCandidateCluster(
            cluster_key="no comp::standard",
            canonical_title="Account Only Title",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NNOCOMP0003",
                title="Account Only Title",
                edition="Standard",
                us_list_price_usd=Decimal("20.00"),
                is_on_sale=False,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=940003,
                    title="Account Only Title общий аккаунт Xbox",
                    price_usd=Decimal("4.00"),
                    seller_id=999000,
                    seller_name="AccSeller",
                    sales_count=5,
                    from_xbox_code_facet=True,
                )
            ],
        ),
    ]

    mock_disc_modes = MagicMock(spec=PlatiFirstDiscovery)
    mock_disc_modes.discover_candidates = AsyncMock(
        return_value=(rot_clusters, DiscoveryStats(clusters_formed=3))
    )

    def rev_handler(request: httpx.Request) -> httpx.Response:
        if "api.digiseller.ru/api/reviews" in str(request.url):
            return httpx.Response(200, json={"retval": 0, "review": []})
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(rev_handler)) as http:
        eng_balanced = WinnerFinderEngine(http, discovery=mock_disc_modes, use_llm=False, mode="balanced")
        async with db_setup() as session:
            rep_bal = await eng_balanced.run(session, max_candidates=10, fetch_live_store=False, now=now_utc)

        eng_rotation = WinnerFinderEngine(http, discovery=mock_disc_modes, use_llm=False, mode="rotation")
        async with db_setup() as session:
            rep_rot = await eng_rotation.run(session, max_candidates=10, fetch_live_store=False, now=now_utc)

    assert len(rep_bal.winners) == 0
    assert len(rep_bal.near_misses) == 3
    reasons = {nm.xbox_product_id: nm.rejection_reason for nm in rep_bal.near_misses}
    assert reasons["9NOVERBAL002"] == "cost > max_account_balance"
    assert reasons["9NROTA000001"] == "profit $1.41 < $1.50"
    assert reasons["9NNOCOMP0003"] == "no verified 25-digit competitor"

    cli_txt = format_cli_report_summary(rep_bal)
    assert "TOP-10 NEAR-MISS DIAGNOSTIC SUMMARY" in cli_txt
    assert "cost > max_account_balance" in cli_txt
    assert "profit $1.41 < $1.50" in cli_txt

    assert len(rep_rot.winners) == 1
    assert rep_rot.winners[0].xbox_game.product_id == "9NROTA000001"
    assert rep_rot.winners[0].profit_tier == "tier_a_under_30"


async def test_impulse_tier_demand_proof_gate_turnover_ranking_and_min_price_499(
    db_setup, wf_settings, monkeypatch
):
    """
    Verify High-Turnover Winner Finder upgrades:
      1. XboxCatalogClient.fetch_expanded_catalog lowers minimum price filter to $4.99.
      2. Mandatory DemandProof gate rejects dead/unproven $55 pre-orders (0 rev7d & <15 top3 sales)
         while passing games with >=15 top3 sales or >=1 7d review.
      3. Impulse Tier (<$20) passes >= $1.00 in rotation mode & >= $1.25 in balanced mode.
      4. rank_winners prioritizes Daily Turnover Score (demand_velocity * competitiveness).
    """
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from src.modules.winner_finder.engine import rank_winners
    from src.modules.winner_finder.schemas import DiscoveryStats

    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    # 1. XboxCatalogClient $4.99 minimum SKU filter check
    sample_catalog = {
        "Products": [
            {
                "ProductId": "9NCHEAP399",
                "LocalizedProperties": [{"ProductTitle": "Too Cheap Game"}],
                "DisplaySkuAvailabilities": [
                    {
                        "Availabilities": [
                            {
                                "Actions": ["Purchase", "Gift"],
                                "OrderManagementData": {"Price": {"CurrencyCode": "USD", "ListPrice": 3.99, "MSRP": 3.99}},
                            }
                        ]
                    }
                ],
            },
            {
                "ProductId": "9NIMPULSE599",
                "LocalizedProperties": [{"ProductTitle": "Dying Light 2 Stay Human"}],
                "DisplaySkuAvailabilities": [
                    {
                        "Availabilities": [
                            {
                                "Actions": ["Purchase", "Gift"],
                                "OrderManagementData": {"Price": {"CurrencyCode": "USD", "ListPrice": 5.99, "MSRP": 59.99}},
                            }
                        ]
                    }
                ],
            },
        ]
    }

    def xbox_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "reco-public.rec.mp.microsoft.com" in url:
            return httpx.Response(200, json={"Items": [{"Id": "9NCHEAP399"}, {"Id": "9NIMPULSE599"}]})
        if "displaycatalog.mp.microsoft.com" in url:
            return httpx.Response(200, json=sample_catalog)
        return httpx.Response(404, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(xbox_handler)) as xhttp:
        xc = XboxCatalogClient(xhttp, min_delay_s=0.0)
        expanded = await xc.fetch_expanded_catalog(collections=("Deal",))
        assert [g.product_id for g in expanded] == ["9NIMPULSE599"]

    # 2. Evaluate Impulse Tier (<$20), DemandProof rejection on dead AAA, and turnover ranking
    ok_imp_bal, tier_ib, req_ib = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("12.00"),
        expected_net_profit_usd=Decimal("1.10"),
        is_high_velocity=True,
        mode="balanced",
    )
    assert ok_imp_bal is False and tier_ib == "tier_impulse_under_20" and req_ib == Decimal("1.25")
    ok_imp_rot, tier_ir, req_ir = evaluate_profit_tier(
        suggested_sell_price_usd=Decimal("12.00"),
        expected_net_profit_usd=Decimal("1.10"),
        is_high_velocity=True,
        mode="rotation",
    )
    assert ok_imp_rot is True and tier_ir == "tier_impulse_under_20" and req_ir == Decimal("1.00")

    now_utc = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
    fernet_key = Fernet.generate_key()
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="imp@outlook.com",
                encrypted_password=encrypt("Pw!1", fernet_key),
                encrypted_totp_secret=encrypt('{"type":"manual"}', fernet_key),
                proxy_url="http://127.0.0.1:9999",
                balance_usd=500.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        await session.commit()

    # - 9NIMPULSE10: Xbox cost $10.00 -> net $8.50; comp $10.16 -> sell $10.11 -> profit $1.10 (passes rotation >= $1.00!)
    # - 9NFASTDL20: Xbox cost $12.00 -> net $10.20; comp $13.05 -> sell $13.00 -> profit $2.15 (passes both!)
    # - 9NDEADPRAG: Xbox cost $45.00 -> net $38.25; comp $55.00 -> sell $54.95 -> big profit $13.95 BUT 0 rev7d & 2 sales -> REJECTED!
    clusters = [
        DiscoveredCandidateCluster(
            cluster_key="impulse rot::standard",
            canonical_title="Impulse Fast Game",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NIMPULSE10",
                title="Impulse Fast Game",
                edition="Standard",
                us_list_price_usd=Decimal("29.99"),
                us_sale_price_usd=Decimal("10.00"),
                is_on_sale=True,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=710001,
                    title="Impulse Fast Game Xbox Key",
                    price_usd=Decimal("10.16"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    sales_count=22,
                    from_xbox_code_facet=True,
                    description="Official 25-digit Xbox key",
                )
            ],
        ),
            DiscoveredCandidateCluster(
                cluster_key="dl2::standard",
                canonical_title="Dying Light 2: Stay Human - Reloaded Edition",
                edition="Standard",
                xbox_game=XboxGameData(
                    product_id="9NFASTDL20",
                    title="Dying Light 2: Stay Human - Reloaded Edition",
                    edition="Standard",
                    us_list_price_usd=Decimal("59.99"),
                    us_sale_price_usd=Decimal("12.00"),
                    is_on_sale=True,
                    is_giftable=True,
                ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=720001,
                    title="Dying Light 2: Stay Human - Reloaded Edition Xbox Key",
                    price_usd=Decimal("13.05"),
                    seller_id=322612,
                    seller_name="FreshKeys",
                    sales_count=85,
                    from_xbox_code_facet=True,
                    description="Official 25-digit Xbox key",
                ),
                PlatiRawListing(
                    product_id=720002,
                    title="Dying Light 2: Stay Human - Reloaded Edition Xbox Key US",
                    price_usd=Decimal("13.40"),
                    seller_id=278387,
                    seller_name="LMAO_94",
                    sales_count=102,
                    from_xbox_code_facet=True,
                    description="Official 25-digit Xbox key",
                ),
            ],
        ),
        DiscoveredCandidateCluster(
            cluster_key="dead preorder::standard",
            canonical_title="Pragmata Dead Niche",
            edition="Standard",
            xbox_game=XboxGameData(
                product_id="9NDEADPRAG",
                title="Pragmata Dead Niche",
                edition="Standard",
                us_list_price_usd=Decimal("45.00"),
                is_on_sale=False,
                is_giftable=True,
            ),
            competitor_listings=[
                PlatiRawListing(
                    product_id=730001,
                    title="Pragmata Dead Niche Xbox Key",
                    price_usd=Decimal("55.00"),
                    seller_id=999123,
                    seller_name="NoSalesSeller",
                    sales_count=2,
                    from_xbox_code_facet=True,
                    description="Official 25-digit Xbox key",
                )
            ],
        ),
    ]

    def wf_handler(request: httpx.Request) -> httpx.Response:
        if "api.digiseller.ru/api/reviews" in str(request.url):
            pid = int(request.url.params.get("product_id", "0"))
            if pid in (720001, 720002):
                revs = [{"id": i, "dateUtc": "10.12.2026 12:00:00", "type": "good"} for i in range(6)]
                return httpx.Response(200, json={"retval": 0, "review": revs})
            return httpx.Response(200, json={"retval": 0, "review": []})
        return httpx.Response(404, json={})

    mock_disc = MagicMock(spec=PlatiFirstDiscovery)
    mock_disc.discover_candidates = AsyncMock(return_value=(clusters, DiscoveryStats()))

    async with httpx.AsyncClient(transport=httpx.MockTransport(wf_handler)) as http:
        eng = WinnerFinderEngine(http, discovery=mock_disc, use_llm=False)
        async with db_setup() as session:
            rep = await eng.run(session, max_candidates=20, mode="rotation", now=now_utc)

    winner_pids = [w.xbox_game.product_id for w in rep.winners]
    assert winner_pids == ["9NFASTDL20", "9NIMPULSE10"]  # Ranked highest Daily Turnover first!
    assert rep.winners[0].score_breakdown["daily_turnover"] >= rep.winners[1].score_breakdown["daily_turnover"]
    rejected_map = {r.xbox_game.product_id: r for r in rep.rejected_candidates}
    assert "9NDEADPRAG" in rejected_map
    assert "gate3_unproven_demand" in (rejected_map["9NDEADPRAG"].gate_failure_reason or "")


async def test_groq_model_default_429_retry_400_fallback_and_resilient_json(monkeypatch):
    """
    Verify Task 1:
      - Default classifier model is ``llama-3.1-8b-instant`` with fallback ``llama-3.3-70b-versatile``.
      - HTTP 429 retries with backoff and recovers.
      - HTTP 400 (``json_validate_failed``) automatically retries without ``response_format``
        and parses fenced markdown JSON cleanly.
      - Model error (503) falls back to ``llama-3.3-70b-versatile``.
    """
    from src.modules.winner_finder.classifier import (
        GroqClassifierClient,
        _extract_json_object,
    )

    assert settings.GROQ_CLASSIFIER_MODEL == "llama-3.1-8b-instant"
    assert settings.GROQ_CLASSIFIER_FALLBACK_MODEL == "llama-3.3-70b-versatile"

    fenced = 'Sure, here is the JSON:\n```json\n{"product_match": true, "edition_match": true, "platform_match": true, "region_match": true, "delivery_type": "key_25digit", "confidence": 0.94, "rejection_reason": ""}\n```'
    assert _extract_json_object(fenced)["delivery_type"] == "key_25digit"

    sent_payloads: list[dict] = []
    call_idx = 0

    def groq_handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        call_idx += 1
        body = json.loads(request.content.decode("utf-8"))
        sent_payloads.append(body)
        # Call 1: 429 rate limit -> Call 2: 400 json_validate_failed -> Call 3: raw JSON fenced success
        if call_idx == 1:
            return httpx.Response(429, headers={"Retry-After": "0"}, text="rate_limit_exceeded")
        if call_idx == 2:
            assert body.get("model") == "llama-3.1-8b-instant"
            assert body.get("response_format") == {"type": "json_object"}
            return httpx.Response(400, json={"error": {"code": "json_validate_failed"}})
        if call_idx == 3:
            assert body.get("model") == "llama-3.1-8b-instant"
            assert "response_format" not in body
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": fenced}}]},
            )
        # Second test invoke: 503 on 8b-instant -> fallback to llama-3.3-70b-versatile
        if body.get("model") == "llama-3.1-8b-instant":
            return httpx.Response(503, text="model overloaded")
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": '{"product_match": true, "edition_match": true, "platform_match": true, "region_match": true, "delivery_type": "key_25digit", "confidence": 0.91, "rejection_reason": ""}'
                        }
                    }
                ]
            },
        )

    listing = PlatiRawListing(
        product_id=777001,
        title="Hogwarts Legacy Xbox Series X|S Argentina",
        price_usd=Decimal("15.00"),
        from_xbox_code_facet=True,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(groq_handler)) as http:
        client = GroqClassifierClient(
            http,
            api_key="test-key",
            min_delay_s=0.0,
            retry_backoffs=(0.0, 0.0),
        )
        res1 = await client.classify(
            xbox_title="Hogwarts Legacy",
            target_edition="Standard",
            xbox_us_price_usd=Decimal("69.99"),
            listing=listing,
            anomaly_reasons=["ambiguous_delivery_type"],
        )
        assert res1 is not None and res1.delivery_type == "key_25digit"
        assert call_idx == 3

        res2 = await client.classify(
            xbox_title="Hogwarts Legacy",
            target_edition="Standard",
            xbox_us_price_usd=Decimal("69.99"),
            listing=listing,
            anomaly_reasons=["ambiguous_delivery_type"],
        )
        assert res2 is not None and res2.confidence >= 0.90
        assert sent_payloads[-1]["model"] == "llama-3.3-70b-versatile"


async def test_14_day_classification_cache_second_pass_zero_groq_and_pruning(
    db_setup, wf_settings, monkeypatch
):
    """
    Verify Task 1:
      - First WinnerFinderEngine.run classifies an ambiguous listing via Groq and saves it to
        SystemSetting('WF_LLM_CLASSIFICATION_CACHE').
      - Second run within 14 days serves from cache with ZERO Groq HTTP calls.
      - Entries older than 14 days are pruned automatically.
      - Unambiguous regional 25-digit key with explicit 25-digit/redeem proof & matching peers
        settles deterministically with 0 Groq calls.
    """
    from src.db.models import SystemSetting
    from src.modules.winner_finder.schemas import DiscoveryStats
    from src.modules.winner_finder.classifier import (
        CLASSIFICATION_CACHE_KEY,
        FourLayerClassifier,
        GroqClassifierClient,
        prune_classification_cache,
    )

    monkeypatch.setattr(settings, "LLM_API_KEY", "test-groq-key")

    now_utc = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)
    pruned = prune_classification_cache(
        {
            "1:old": {"verdict": "pass", "edition": "Standard", "reason": "", "ts": (now_utc - timedelta(days=15)).isoformat()},
            "2:fresh": {"verdict": "fail", "edition": "Standard", "reason": "account", "ts": (now_utc - timedelta(days=2)).isoformat()},
        },
        now_utc=now_utc,
    )
    assert "1:old" not in pruned and "2:fresh" in pruned

    # Unambiguous regional key with explicit 25-digit proof + matching peer median settles without Groq
    async with httpx.AsyncClient() as http:
        clf_det = FourLayerClassifier(use_llm=False)
        peers = [
            PlatiRawListing(
                product_id=881001,
                title="RDR2 Ultimate Edition Xbox Series X|S Key (AR)",
                price_usd=Decimal("16.50"),
                from_xbox_code_facet=True,
                description="Official 25-digit digital code for redeem.microsoft.com",
            ),
            PlatiRawListing(
                product_id=881002,
                title="RDR2 Ultimate Edition Xbox Series X|S Key (TR)",
                price_usd=Decimal("17.90"),
                from_xbox_code_facet=True,
                description="25-значный цифровой ключ активации Microsoft",
            ),
        ]
        det_verdict = await clf_det.classify_listing(
            xbox_title="Red Dead Redemption 2: Ultimate Edition",
            target_edition="Ultimate",
            xbox_us_effective_price=Decimal("99.99"),
            listing=peers[0],
            peers=peers,
        )
        assert det_verdict.passed is True
        assert det_verdict.llm_invoked is False

    groq_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal groq_calls
        url_str = str(request.url)
        if "chat/completions" in url_str:
            groq_calls += 1
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": '{"product_match": true, "edition_match": true, "platform_match": true, "region_match": true, "delivery_type": "key_25digit", "confidence": 0.95, "rejection_reason": ""}'
                            }
                        }
                    ]
                },
            )
        if "api.digiseller.ru/api/reviews" in url_str:
            return httpx.Response(
                200,
                json={"retval": 0, "review": [{"id": i, "dateUtc": "12.12.2026 10:00:00", "type": "good"} for i in range(5)]},
            )
        return httpx.Response(404, json={})

    ambiguous_cluster = DiscoveredCandidateCluster(
        cluster_key="sekiro::standard",
        canonical_title="Sekiro: Shadows Die Twice",
        edition="Standard",
        xbox_game=XboxGameData(
            product_id="9NSEKIRO0001",
            title="Sekiro: Shadows Die Twice",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("15.00"),
            is_on_sale=True,
            is_giftable=True,
        ),
        competitor_listings=[
            PlatiRawListing(
                product_id=882001,
                title="SEKIRO SHADOWS DIE TWICE X S ARG",
                price_usd=Decimal("19.99"),
                sales_count=55,
                from_xbox_code_facet=False,
                description="Instant delivery digital Xbox release",  # no "key" keyword -> ambiguous -> Groq
            )
        ],
    )
    mock_disc = MagicMock(spec=PlatiFirstDiscovery)
    mock_disc.discover_candidates = AsyncMock(return_value=([ambiguous_cluster], DiscoveryStats()))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        llm = GroqClassifierClient(http, api_key="test-groq-key", min_delay_s=0.0)
        clf = FourLayerClassifier(llm_client=llm, use_llm=True)
        eng = WinnerFinderEngine(http, discovery=mock_disc, classifier=clf, use_llm=True)
        async with db_setup() as session:
            rep1 = await eng.run(session, max_candidates=10, now=now_utc)
        assert groq_calls == 1
        assert len(rep1.winners) == 1

        async with db_setup() as session:
            cached_row = await session.get(SystemSetting, CLASSIFICATION_CACHE_KEY)
            assert cached_row is not None and "882001:" in (cached_row.value or "")
            rep2 = await eng.run(session, max_candidates=10, now=now_utc + timedelta(hours=6))
        assert groq_calls == 1  # Zero extra Groq calls on second scan!
        assert len(rep2.winners) == 1
        assert rep2.llm_calls_total == 0


async def test_plati_title_noise_stripping_clustering_and_dlc_upgrade_gate(db_setup, wf_settings):
    """
    Verify Task 2 & Task 4:
      - Word-boundary stripping of X S, XS, X|S, SERIES, PC, WIN10, WINDOWS, GIFT, CODE, EU, GLOBAL, ANY REGION
        plus Assassin s -> Assassin's & Tom Clancy s -> Tom Clancy's merges Plati noisy titles into parent clusters.
      - WinnerFinderEngine rejects Upgrade / Add-On titles at Gate 1 (``gate1_non_game_dlc_or_upgrade``).
    """
    from src.modules.market_scanner.xbox_catalog import _clean_autosuggest_query
    from src.modules.winner_finder.discovery import normalize_canonical_cluster_key
    from src.modules.winner_finder.schemas import DiscoveryStats

    assert _clean_autosuggest_query("SEKIRO SHADOWS DIE TWICE X S") == "SEKIRO SHADOWS DIE TWICE"
    assert _clean_autosuggest_query("FAR CRY 6 X S WIN10 PC EU GLOBAL") == "FAR CRY 6"
    assert _clean_autosuggest_query("STAR WARS JEDI SURVIVOR X S ANY REGION GIFT CODE") == "STAR WARS JEDI SURVIVOR"
    assert _clean_autosuggest_query("RED DEAD REDEMPTION 2 XS WINDOWS") == "RED DEAD REDEMPTION 2"
    assert _clean_autosuggest_query("The Last of Us Part I X S US") == "The Last of Us Part I"
    assert _clean_autosuggest_query("Assassin s Creed Valhalla X S") == "Assassin's Creed Valhalla"
    assert _clean_autosuggest_query("Tom Clancy s Rainbow Six Siege XS") == "Tom Clancy's Rainbow Six Siege"

    k_plati_1, _, _ = normalize_canonical_cluster_key("SEKIRO SHADOWS DIE TWICE X S WIN 10")
    k_store_1, _, _ = normalize_canonical_cluster_key("Sekiro: Shadows Die Twice")
    assert k_plati_1 == k_store_1

    k_plati_2, _, _ = normalize_canonical_cluster_key("RED DEAD REDEMPTION 2 XS GLOBAL CODE")
    k_store_2, _, _ = normalize_canonical_cluster_key("Red Dead Redemption 2")
    assert k_plati_2 == k_store_2

    k_plati_3, can_3, _ = normalize_canonical_cluster_key("Assassin s Creed Mirage X S")
    k_store_3, _, _ = normalize_canonical_cluster_key("Assassin's Creed Mirage")
    assert k_plati_3 == k_store_3
    assert "Assassin's" in can_3

    upgrade_cluster = DiscoveredCandidateCluster(
        cluster_key="starfield upgrade::standard",
        canonical_title="Starfield Premium Edition Upgrade",
        edition="Standard",
        xbox_game=XboxGameData(
            product_id="9NNS5CDB6CVM",
            title="Starfield Premium Edition Upgrade",
            edition="Standard",
            us_list_price_usd=Decimal("10.49"),
            is_giftable=True,
        ),
        competitor_listings=[
            PlatiRawListing(
                product_id=990123,
                title="Starfield Xbox Key",
                price_usd=Decimal("39.99"),
                sales_count=40,
                from_xbox_code_facet=True,
            )
        ],
    )
    mock_disc = MagicMock(spec=PlatiFirstDiscovery)
    mock_disc.discover_candidates = AsyncMock(return_value=([upgrade_cluster], DiscoveryStats()))
    async with httpx.AsyncClient() as http:
        eng = WinnerFinderEngine(http, discovery=mock_disc, use_llm=False)
        async with db_setup() as session:
            rep = await eng.run(session, max_candidates=10)
    assert len(rep.winners) == 0
    assert rep.rejected_candidates[0].gate_failure_reason == "gate1_non_game_dlc_or_upgrade"


