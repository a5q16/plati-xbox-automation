"""
tests/test_market_scanner.py
============================
Unit tests for Module A (src/modules/market_scanner/) using mocked HTTP
responses (httpx.MockTransport) and an in-memory SQLite database.
No live network calls are made.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Sequence
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.core.config import settings
from src.db.models import (
    Base,
    DigisellerListing,
    MSAccount,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.market_scanner.plati_analyzer import (
    PlatiAnalyzer,
    is_valid_xbox_key_listing,
    parse_product_data_payload,
)
from src.modules.market_scanner.scanner_service import (
    ScannerService,
    compute_effective_funding_rate,
    score_deal,
)
from src.modules.market_scanner.xbox_catalog import (
    XboxCatalogClient,
    parse_displaycatalog_product,
    parse_iso_utc,
)


# ============================================================
#  Fixtures & Helpers
# ============================================================


@pytest_asyncio.fixture(scope="function")
async def db():
    """Fresh in-memory async SQLite DB per test."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False, future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )
    yield session_factory

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


def make_dc_product(
    *,
    product_id: str,
    title: str,
    list_price: float,
    msrp: float,
    end_date: str = "2026-12-10T10:00:00.0000000Z",
    product_type: str = "Game",
    product_kind: str = "Game",
    actions: list[str] | None = None,
    allowed_platforms: list[str] | None = None,
    is_giftable: bool | None = True,
    is_trial: bool = False,
    remediations: list[dict[str, Any]] | None = None,
    extra_availabilities: list[dict[str, Any]] | None = None,
    cover_uri: str = "//store-images.s-microsoft.com/image/apps.boxart.png",
) -> dict[str, Any]:
    """Build a realistic Microsoft DisplayCatalog Product JSON object."""
    if actions is None:
        actions = ["Browse", "Details", "Gift", "Purchase", "Redeem"]
    if allowed_platforms is None:
        allowed_platforms = ["Windows.Xbox"]

    av: dict[str, Any] = {
        "AvailabilityId": "AVAIL001",
        "Actions": actions,
        "Conditions": {
            "EndDate": end_date,
            "ClientConditions": {
                "AllowedPlatforms": [{"PlatformName": p} for p in allowed_platforms]
            },
        },
        "OrderManagementData": {
            "Price": {
                "CurrencyCode": "USD",
                "ListPrice": list_price,
                "MSRP": msrp,
            }
        },
    }
    if remediations:
        av["Remediations"] = remediations
        av["RemediationRequired"] = True

    availabilities = [av]
    if extra_availabilities:
        availabilities.extend(extra_availabilities)

    sku_props: dict[str, Any] = {"IsTrial": is_trial}
    if is_giftable is not None:
        sku_props["IsGiftable"] = is_giftable

    return {
        "ProductId": product_id,
        "ProductType": product_type,
        "ProductKind": product_kind,
        "LocalizedProperties": [
            {
                "ProductTitle": title,
                "Images": [
                    {"ImagePurpose": "SuperHeroArt", "Uri": "//store-images.s-microsoft.com/hero.jpg"},
                    {"ImagePurpose": "BoxArt", "Uri": cover_uri},
                ],
            }
        ],
        "DisplaySkuAvailabilities": [
            {
                "Sku": {
                    "SkuId": "0010",
                    "SkuType": "Trial" if is_trial else "Full",
                    "Properties": sku_props,
                },
                "Availabilities": availabilities,
            }
        ],
    }


def make_digiseller_detail(
    *,
    product_id: int,
    name: str,
    price_usd: str,
    sells: int = 20,
    good_reviews: int = 18,
    seller_id: int = 77777,
    seller_name: str = "KeyMasterUS",
    info: str = "<attention><delivery>Official 25-digit Xbox digital key. US/Global.</delivery></attention>",
    is_available: int = 1,
    category_id: int = 0,
    section_id: int = 20884,
) -> dict[str, Any]:
    """Build a Digiseller /api/products/{id}/data JSON response mirroring 5957900.json / 5997931.json."""
    usd_val = float(price_usd)
    return {
        "retval": 0,
        "retdesc": "",
        "product": {
            "id": product_id,
            "name": name,
            "price": usd_val,
            "currency": "USD",
            "info": info,
            "add_info": "",
            "collection": "pins",
            "propertygood": 2,
            "is_available": is_available,
            "show_rest": 0,
            "num_in_lock": 0,
            "section_id": section_id,
            "category_id": category_id,
            "breadcrumbs": [],
            "type_good": 1,
            "type": "text",
            "prices": {
                "initial": {"RUB": round(usd_val * 82.27, 2), "USD": usd_val},
                "default": {"RUB": round(usd_val * 83.10, 2), "USD": usd_val},
            },
            "statistics": {
                "sales": sells,
                "sales_hidden": 0,
                "refunds": 0,
                "refunds_hidden": 0,
                "good_reviews": good_reviews,
                "good_reviews_hidden": 0,
                "bad_reviews": 0,
                "bad_reviews_hidden": 0,
            },
            "seller": {
                "id": seller_id,
                "name": seller_name,
            },
        },
    }


def make_cataloguer_payload(products: list[dict[str, Any]]) -> dict[str, Any]:
    """Convert raw search-style product rows into an Option C Cataloguer response."""
    items: list[dict[str, Any]] = []
    for row in products:
        pid = int(row["id"])
        raw_name = str(row.get("name_eng") or row.get("name") or "")
        names: list[dict[str, str]] = []
        if row.get("name"):
            names.append({"locale": "ru-RU", "value": str(row["name"])})
        if row.get("name_eng") or raw_name:
            names.append({"locale": "en-US", "value": str(row.get("name_eng") or raw_name)})
        is_avail = row.get("is_available", 1)
        if is_avail in (0, "0", False):
            # Cataloguer does not return disabled items; skip in Cataloguer mock unless testing list2 OOS
            continue
        items.append(
            {
                "product_id": pid,
                "name": names,
                "price": float(row.get("price_usd") or row.get("price") or 20.0),
                "currency": "USD",
                "total_sales": int(row.get("cnt_sell", 10)),
                "hide_total_sales": False,
                "seller_id": row.get("id_seller"),
                "seller_name": str(row.get("seller_name") or ""),
            }
        )
    return {"retval": 0, "retdesc": "", "content": {"total_count": len(items), "items": items}}


def make_list2_payload(detail_map: dict[int, dict[str, Any]], ids: Sequence[int]) -> list[dict[str, Any]]:
    """Build a public POST /api/products/list2 JSON array from a /data detail_map."""
    out: list[dict[str, Any]] = []
    for pid in ids:
        entry = detail_map.get(int(pid))
        if not entry:
            continue
        prod = entry.get("product") or entry
        prices = prod.get("prices") or {}
        usd = (prices.get("default") or {}).get("USD") or prod.get("price") or 0.0
        stats = prod.get("statistics") or {}
        seller = prod.get("seller") or {}
        out.append(
            {
                "id": int(prod["id"]),
                "id_seller": seller.get("id") or prod.get("id_seller"),
                "name": prod.get("name") or "",
                "info": prod.get("info") or "",
                "add_info": prod.get("add_info") or "",
                "base_currency": "USD",
                "base_price": usd,
                "price_usd": usd,
                "cnt_sell": stats.get("sales", 0),
                "cnt_sell_hidden": stats.get("sales_hidden", 0),
                "in_stock": 1 if prod.get("is_available", 1) not in (0, "0", False) else 0,
            }
        )
    return out


# ============================================================
#  Section 1: XboxCatalogClient & DisplayCatalog Parsing
# ============================================================


class TestXboxCatalog:
    def test_parse_iso_utc_handles_7_digits_and_sentinel(self):
        dt = parse_iso_utc("2026-12-03T10:15:30.1234567Z")
        assert dt == datetime(2026, 12, 3, 10, 15, 30, 123456, tzinfo=timezone.utc)
        assert parse_iso_utc("9998-12-30T00:00:00.0000000Z") is None
        assert parse_iso_utc("9999-12-31T23:59:59Z") is None

    def test_excludes_virtual_currency_and_f2p_and_non_giftable(self):
        # 1. Valid discounted game
        valid_game = parse_displaycatalog_product(
            make_dc_product(
                product_id="9NBLGGH537BL",
                title="Elden Ring Deluxe Edition",
                list_price=39.99,
                msrp=79.99,
                end_date="2026-12-05T10:00:00.0000000Z",
            )
        )
        assert valid_game is not None
        assert valid_game.product_id == "9NBLGGH537BL"
        assert valid_game.edition == "Deluxe"
        assert valid_game.us_list_price_usd == Decimal("79.99")
        assert valid_game.us_sale_price_usd == Decimal("39.99")
        assert valid_game.is_on_sale is True
        assert valid_game.sale_end_at == datetime(2026, 12, 5, 10, 0, 0, tzinfo=timezone.utc)
        assert valid_game.cover_image_url == "https://store-images.s-microsoft.com/image/apps.boxart.png"

        # 2. Virtual currency packs (FC Points, V-Bucks, Shark Cards)
        fc_points = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PFCPTS00001",
                title="EA SPORTS FC 25 - 12000 FC Points",
                list_price=89.99,
                msrp=99.99,
                product_type="Consumable",
            )
        )
        vbucks = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PVBUCKS0001",
                title="Fortnite - 2,800 V-Bucks",
                list_price=22.99,
                msrp=22.99,
            )
        )
        shark_card = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PSHARK00001",
                title="Megalodon Shark Cash Card",
                list_price=84.99,
                msrp=99.99,
            )
        )
        assert fc_points is None
        assert vbucks is None
        assert shark_card is None

        # 3. Free-to-play base game
        f2p = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PFORTNITE01",
                title="Fortnite",
                list_price=0.0,
                msrp=0.0,
            )
        )
        assert f2p is None

        # 4. Non-giftable / PC-only / Trial
        non_giftable = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PNOGIFT0001",
                title="Some Preorder Game",
                list_price=59.99,
                msrp=59.99,
                is_giftable=False,
                actions=["Purchase", "Redeem"],
            )
        )
        pc_only = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PPCONLY0001",
                title="PC Exclusive Game",
                list_price=19.99,
                msrp=29.99,
                allowed_platforms=["Windows.Desktop"],
            )
        )
        trial = parse_displaycatalog_product(
            make_dc_product(
                product_id="9PTRIAL00001",
                title="Trial Game",
                list_price=9.99,
                msrp=9.99,
                is_trial=True,
            )
        )
        assert non_giftable is None
        assert pc_only is None
        assert trial is None

    def test_ignores_game_pass_remediation_offer_and_uses_retail_offer(self):
        """A Game Pass $0.00 / discounted availability with Remediations must be skipped."""
        gp_avail = {
            "AvailabilityId": "GP001",
            "Actions": ["Details", "Purchase", "Fulfill"],
            "Remediations": [{"RemediationId": "GAMEPASS"}],
            "RemediationRequired": True,
            "Conditions": {"EndDate": "2026-12-31T00:00:00Z"},
            "OrderManagementData": {
                "Price": {"CurrencyCode": "USD", "ListPrice": 0.0, "MSRP": 59.99}
            },
        }
        product = make_dc_product(
            product_id="9PGAMEPASS01",
            title="Indiana Jones and the Great Circle",
            list_price=34.99,
            msrp=69.99,
            extra_availabilities=[gp_avail],
        )
        parsed = parse_displaycatalog_product(product)
        assert parsed is not None
        assert parsed.us_sale_price_usd == Decimal("34.99")
        assert parsed.us_list_price_usd == Decimal("69.99")

    def test_parses_real_displaycatalog_split_purchase_and_gift_availabilities(self):
        """Real DisplayCatalog splits Purchase and Gift into separate Availabilities with IsGiftable=None."""
        gift_avail = {
            "AvailabilityId": "AV_GIFT",
            "Actions": ["Details", "Browse", "Curate", "Gift"],
            "Conditions": {
                "EndDate": "2026-12-03T09:59:59.0000000Z",
                "ClientConditions": {"AllowedPlatforms": [{"PlatformName": "Windows.Xbox"}]},
            },
            "OrderManagementData": {
                "Price": {"CurrencyCode": "USD", "ListPrice": 14.99, "MSRP": 59.99}
            },
        }
        product = make_dc_product(
            product_id="9N2ZDN7NWQKV",
            title="Red Dead Redemption 2",
            list_price=14.99,
            msrp=59.99,
            end_date="2026-12-03T09:59:59.0000000Z",
            is_giftable=None,
            actions=["Details", "Purchase", "Browse", "Curate", "Redeem"],
            extra_availabilities=[gift_avail],
        )
        parsed = parse_displaycatalog_product(product)
        assert parsed is not None
        assert parsed.product_id == "9N2ZDN7NWQKV"
        assert parsed.us_list_price_usd == Decimal("59.99")
        assert parsed.us_sale_price_usd == Decimal("14.99")
        assert parsed.is_on_sale is True

    @pytest.mark.asyncio
    async def test_fetch_deals_and_top_games_with_retry_and_dedup(self):
        attempts = {"dc": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            url_str = str(request.url)
            if "xbox.com/en-US/games/browse" in url_str:
                if "Price=OnSale" in url_str:
                    state = {
                        "core2": {
                            "channels": {
                                "channelData": {
                                    "DEALS_CHAN": {
                                        "data": {
                                            "products": [{"productId": "9NGAME000001"}],
                                            "encodedCT": "PAGE2_CT",
                                        }
                                    }
                                }
                            }
                        }
                    }
                    return httpx.Response(
                        200,
                        text=f"<html><script>window.__PRELOADED_STATE__ = {json.dumps(state)};</script></html>",
                    )
                return httpx.Response(
                    200,
                    json={
                        "channels": {
                            "TOP_CHAN": {
                                "data": {
                                    "products": [
                                        {"productId": "9NGAME000001"},  # duplicate across lists
                                        {"productId": "9NGAME000002"},
                                    ],
                                    "encodedCT": None,
                                }
                            }
                        }
                    },
                )
            if "emerald.xboxservices.com/xboxcomfd/browse" in url_str:
                return httpx.Response(
                    200,
                    json={
                        "channels": {
                            "DEALS_CHAN": {
                                "products": [{"productId": "9NVBUCKS0002"}],
                                "encodedCT": None,
                            }
                        }
                    },
                )
            if "displaycatalog.mp.microsoft.com" in url_str:
                attempts["dc"] += 1
                if attempts["dc"] == 1:
                    # Simulate transient 429 rate limit once
                    return httpx.Response(429, headers={"Retry-After": "0"})
                return httpx.Response(
                    200,
                    json={
                        "Products": [
                            make_dc_product(
                                product_id="9NGAME000001",
                                title="Cyberpunk 2077: Ultimate Edition",
                                list_price=39.99,
                                msrp=79.99,
                            ),
                            make_dc_product(
                                product_id="9NVBUCKS0002",
                                title="Fortnite 5000 V-Bucks",
                                list_price=31.99,
                                msrp=36.99,
                            ),
                            make_dc_product(
                                product_id="9NGAME000002",
                                title="Elden Ring",
                                list_price=59.99,
                                msrp=59.99,
                                end_date="9998-12-30T00:00:00.0000000Z",
                            ),
                        ]
                    },
                )
            raise AssertionError(f"Unexpected URL: {url_str}")

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            catalog = XboxCatalogClient(
                client, min_delay_s=0.0, base_backoff_s=0.0, max_retries=2
            )
            games = await catalog.fetch_deals_and_top_games()

        assert attempts["dc"] == 2
        assert len(games) == 2
        by_id = {g.product_id: g for g in games}
        assert "9NVBUCKS0002" not in by_id
        assert by_id["9NGAME000001"].edition == "Ultimate"
        assert by_id["9NGAME000001"].is_on_sale is True
        assert by_id["9NGAME000002"].edition == "Standard"
        assert by_id["9NGAME000002"].is_on_sale is False
        assert by_id["9NGAME000002"].sale_end_at is None


# ============================================================
#  Section 2: PlatiAnalyzer (Key-Only & Edition Matching)
# ============================================================


class TestPlatiAnalyzer:
    @pytest.mark.parametrize(
        "listing_title,description,expected_ok",
        [
            # ---- Valid 25-digit Xbox keys (must be ACCEPTED) ----
            ("Elden Ring Xbox Series X|S Key (Global / US)", "25-digit official key", True),
            (
                "ELDEN RING Ключ 25 символов Xbox One / Series X|S",
                "Официальный цифровой ключ. Не аккаунт, без входа и без VPN.",
                True,
            ),
            # VPN/Argentina/Turkey/Nigeria/Egypt/Brazil keys are REAL competitors on Plati.market:
            # buyers sort by "Cheap ones first" so a $16.90 Argentina VPN key IS the true #1.
            ("Elden Ring Xbox Key Argentina", "Requires Argentina VPN activation", True),
            ("Elden Ring Xbox Key (VPN)", "Нужен VPN для активации", True),
            ("Elden Ring Xbox Key (Nigeria)", "25-digit Nigeria key", True),
            ("Elden Ring Xbox Key Turkey VPN", "Activation via VPN Turkey region", True),
            ("Elden Ring Xbox Key Brazil Global", "25-digit key, VPN Brazil activation", True),
            # ---- Strictly rejected: account sharing, rent, offline, platform, DLC ----
            ("Elden Ring Xbox Series X|S Покупка на аккаунт", "Быстрая покупка на ваш аккаунт", False),
            ("Elden Ring Shared Account Xbox Series X|S", "Общий аккаунт, оффлайн", False),
            ("Elden Ring (Аренда / P1 / Offline)", "Play offline from shared home account", False),
            ("Elden Ring Home Console Activation Xbox", "Сделать домашней консолью", False),
            ("Elden Ring Xbox Турция Покупка с заходом", "Login and password required", False),
            ("Elden Ring Xbox Key", "Требуются данные от аккаунта и вход в ваш аккаунт", False),
            ("Elden Ring Xbox Key", "Please provide your login and password", False),
            ("Elden Ring Xbox Key", "We purchase on your Microsoft account with login", False),
            # Bonus gift ("подарок"), VPN activation & region change instructions are ALLOWED
            (
                "Elden Ring Xbox Key",
                "25-digit key. Активация через VPN Аргентина, смена региона аккаунта. Подарок за отзыв!",
                True,
            ),
            # Competing platforms / DLCs
            ("Elden Ring Steam Key Global", "PC Steam key", False),
            ("Elden Ring Shadow of the Erdtree DLC Xbox Key", "Expansion key", False),
        ],
    )
    def test_digital_key_filter_rules(
        self, listing_title: str, description: str, expected_ok: bool
    ):
        ok, _ = is_valid_xbox_key_listing(
            xbox_title="Elden Ring",
            xbox_edition="Standard",
            listing_title=listing_title,
            listing_description=description,
            seller_id=99999,
        )
        assert ok is expected_ok

    def test_vpn_region_keys_accepted_and_ranked_by_price(self):
        """
        Argentina/Turkey/VPN/Global Xbox keys compete directly with US keys on Plati.market.
        A $16.90 Argentina VPN key IS the true #1 cheapest competitor — it must be ACCEPTED
        and ranked above a $19.30 plain US key. Only account-sharing, offline/rent, DLC,
        cosmetic packs, currency, wrong platforms, and edition mismatches are rejected.

        Covers: Warhammer 40,000: Space Marine 2 ($16.90 by Gamesfor_Xbox) & RDR2 Ultimate ($15.98 by NeMeNi).
        """
        # Accept: Argentina VPN Xbox key even when Xbox title uses "40,000:" and Plati omits/keeps comma
        for x_title, l_title in [
            (
                "Warhammer 40,000: Space Marine 2",
                "Warhammer 40,000: Space Marine 2 Xbox Key Argentina VPN",
            ),
            (
                "Warhammer 40,000: Space Marine 2",
                "Warhammer 40000 Space Marine 2 Xbox Series X|S Key (Argentina VPN)",
            ),
            (
                "Warhammer 40000 Space Marine 2",
                "Warhammer 40,000: Space Marine 2 Xbox Key Argentina VPN",
            ),
        ]:
            ok_arg, reason = is_valid_xbox_key_listing(
                xbox_title=x_title,
                xbox_edition="Standard",
                listing_title=l_title,
                listing_description=(
                    "Official 25-digit Xbox key. Activation via Argentina VPN. "
                    "Sign in to your Microsoft account on redeem.microsoft.com."
                ),
                seller_id=99991,
            )
            assert ok_arg is True, f"Argentina VPN key ({x_title!r} vs {l_title!r}) failed: {reason}"

        # Accept: RDR2 Ultimate with VPN/Turkey/Argentina activation text ($15.98 NeMeNi case)
        ok_rdr2, reason_rdr2 = is_valid_xbox_key_listing(
            xbox_title="Red Dead Redemption 2: Ultimate Edition",
            xbox_edition="Ultimate",
            listing_title="Red Dead Redemption 2: Ultimate Edition XBOX ONE X|S KEY (Argentina / VPN)",
            listing_description="Official 25-digit key. Requires Argentina VPN to redeem. Not an account.",
            seller_id=99992,
        )
        assert ok_rdr2 is True, f"RDR2 Ultimate VPN key must be accepted, got: {reason_rdr2}"

        # Accept: Turkey & Global VPN Xbox keys
        ok_turkey, reason2 = is_valid_xbox_key_listing(
            xbox_title="Warhammer 40,000: Space Marine 2",
            xbox_edition="Standard",
            listing_title="Warhammer 40,000 Space Marine 2 Xbox Series X|S Key Turkey",
            listing_description="25-digit key. VPN Turkey required for activation.",
            seller_id=99993,
        )
        assert ok_turkey is True, f"Turkey VPN key must be accepted, got: {reason2}"

        ok_vpn, reason3 = is_valid_xbox_key_listing(
            xbox_title="Warhammer 40,000: Space Marine 2",
            xbox_edition="Standard",
            listing_title="Warhammer 40000 Space Marine 2 Xbox Key Global VPN",
            listing_description="Digital key. VPN activation required.",
            seller_id=99994,
        )
        assert ok_vpn is True, f"Global VPN key must be accepted, got: {reason3}"

        # Reject: Accounts / shared / offline / rent / home / общий / пароль / покупка на ваш
        for bad_title, bad_desc in [
            ("Warhammer 40,000: Space Marine 2 Xbox Account", "Покупка на ваш профиль."),
            ("Warhammer 40,000: Space Marine 2 Покупка на ваш Xbox", "25-digit info"),
            ("Warhammer 40,000: Space Marine 2 Xbox Общий", "25-digit key"),
            ("Warhammer 40,000: Space Marine 2 Xbox Key", "Shared offline P2 rent key"),
            ("Warhammer 40,000: Space Marine 2 Xbox Home", "25-digit key"),
        ]:
            ok_bad, _ = is_valid_xbox_key_listing(
                xbox_title="Warhammer 40,000: Space Marine 2",
                xbox_edition="Standard",
                listing_title=bad_title,
                listing_description=bad_desc,
                seller_id=99995,
            )
            assert ok_bad is False, f"Account/rent listing must be rejected: {bad_title!r}"

        # Reject: DLC / Cosmetic Packs / Currency (even without literal word 'DLC')
        for bad_dlc in [
            "Warhammer 40,000: Space Marine 2 Cosmetic Pack Xbox Key",
            "Warhammer 40,000: Space Marine 2 Season Pass Xbox Key",
            "Warhammer 40,000: Space Marine 2 Upgrade Xbox Key",
            "Warhammer 40,000: Space Marine 2 Expansion Xbox Key",
            "Warhammer 40,000: Space Marine 2 1000 Points Xbox Key",
            "Warhammer 40,000: Space Marine 2 500 Coins Xbox Key",
            "Warhammer 40,000: Space Marine 2 Currency Pack Xbox Key",
            "Warhammer 40,000: Space Marine 2 Add-On Xbox Key",
        ]:
            ok_dlc, _ = is_valid_xbox_key_listing(
                xbox_title="Warhammer 40,000: Space Marine 2",
                xbox_edition="Standard",
                listing_title=bad_dlc,
                listing_description="25-digit Xbox key",
                seller_id=99996,
            )
            assert ok_dlc is False, f"DLC/Cosmetic/Currency must be rejected: {bad_dlc!r}"

        # Reject: Wrong platforms (steam, psn, ps4, ps5, playstation, epic, rockstar, uplay, pc only)
        for bad_plat in [
            "Warhammer 40,000: Space Marine 2 Steam Xbox Key",
            "Warhammer 40,000: Space Marine 2 PSN PS5 Xbox Key",
            "Warhammer 40,000: Space Marine 2 PS4 PlayStation Key",
            "Warhammer 40,000: Space Marine 2 Epic Key Xbox",
            "Warhammer 40,000: Space Marine 2 Rockstar Key Xbox",
            "Warhammer 40,000: Space Marine 2 Uplay Key Xbox",
            "Warhammer 40,000: Space Marine 2 PC Only Xbox Key",
        ]:
            ok_plat, _ = is_valid_xbox_key_listing(
                xbox_title="Warhammer 40,000: Space Marine 2",
                xbox_edition="Standard",
                listing_title=bad_plat,
                listing_description="25-digit key",
                seller_id=99997,
            )
            assert ok_plat is False, f"Wrong platform must be rejected: {bad_plat!r}"

        # Sanity: game whose own title contains "Epic" is NOT falsely rejected as Epic platform
        ok_epic_mickey, reason_em = is_valid_xbox_key_listing(
            xbox_title="Disney Epic Mickey: Rebrushed",
            xbox_edition="Standard",
            listing_title="Disney Epic Mickey: Rebrushed Xbox Series X|S Key",
            listing_description="25-digit Xbox key",
            seller_id=99998,
        )
        assert ok_epic_mickey is True, reason_em

    def test_vpn_description_allowed_regardless_of_region(self):
        """
        VPN mentions in description are now ALWAYS allowed for Xbox key listings.
        Only account-sharing/login/offline/home-console patterns are hard-rejected.
        This reflects that Argentina/Turkey/Global VPN keys are genuine 25-digit Xbox keys.
        """
        allowed_vpn_cases = [
            (
                "Elden Ring Xbox Series X|S Key (US)",
                "25-digit official key. Requires US VPN activation to redeem.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "Цифровой 25-значный ключ. Для активации требуется VPN США (USA).",
            ),
            (
                "Elden Ring Xbox Series X|S Ключ 25 символов",
                "Активация через ВПН региона США.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "25-digit key. Requires VPN activation.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "25-digit key. Requires Argentina VPN activation.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "25-digit key. Нужен VPN Турция.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "25-digit key. Requires Nigeria / Egypt / Brazil / India VPN.",
            ),
        ]
        for title, desc in allowed_vpn_cases:
            ok, reason = is_valid_xbox_key_listing(
                xbox_title="Elden Ring",
                xbox_edition="Standard",
                listing_title=title,
                listing_description=desc,
                seller_id=99999,
            )
            assert ok is True, f"Expected allowed for ({title!r}, {desc!r}), got {reason}"

        always_rejected_cases = [
            (
                "Elden Ring Xbox Series X|S Key (US)",
                "25-digit key. Account login with US VPN.",
            ),
            (
                "Elden Ring Xbox Series X|S Key (US)",
                "25-digit key. Shared offline P1 P2 P3, US VPN.",
            ),
            (
                "Elden Ring Xbox Series X|S Key",
                "Покупка на ваш профиль с заходом.",
            ),
        ]
        for title, desc in always_rejected_cases:
            ok, _ = is_valid_xbox_key_listing(
                xbox_title="Elden Ring",
                xbox_edition="Standard",
                listing_title=title,
                listing_description=desc,
                seller_id=99999,
            )
            assert ok is False, f"Expected rejected for ({title!r}, {desc!r})"

    @pytest.mark.asyncio
    async def test_vpn_argentina_key_ranked_number_one_ahead_of_us_key(self):
        """
        A $16.90 Argentina VPN key (Gamesfor_Xbox, 44 sales) must be accepted as #1
        and ranked ahead of $19.30 and $20.38 keys, while $8.99 Xbox Accounts and
        $5.90 Cosmetic Packs remain strictly rejected and never fetched via /data.
        """
        search_payload = {
            "retval": 0,
            "products": [
                # Rejected: Xbox Account ($8.99) — must be pre-filtered
                {
                    "id": 2004,
                    "name": "Warhammer 40,000: Space Marine 2 Xbox Account",
                    "id_seller": 10004,
                    "price_usd": "8.99",
                },
                # Rejected: Cosmetic Pack ($5.90, without literal 'DLC') — must be pre-filtered
                {
                    "id": 2005,
                    "name": "Warhammer 40,000: Space Marine 2 Ultramarines Cosmetic Pack Xbox",
                    "id_seller": 10005,
                    "price_usd": "5.90",
                },
                # #1 cheapest valid: Argentina VPN key at $16.90 by Gamesfor_Xbox
                {
                    "id": 2001,
                    "name": "Warhammer 40,000: Space Marine 2 Xbox Key Argentina VPN",
                    "id_seller": 10001,
                    "price_usd": "16.90",
                },
                # #2: plain US key at $19.30
                {
                    "id": 2002,
                    "name": "Warhammer 40000 Space Marine 2 Xbox Series X|S Key US",
                    "id_seller": 10002,
                    "price_usd": "19.30",
                },
                # #3: Global key at $20.38
                {
                    "id": 2003,
                    "name": "Warhammer 40,000: Space Marine 2 Xbox Key Global",
                    "id_seller": 10003,
                    "price_usd": "20.38",
                },
            ],
        }

        detail_map = {
            2001: make_digiseller_detail(
                product_id=2001,
                name="Warhammer 40,000: Space Marine 2 Xbox Key Argentina VPN",
                price_usd="16.90",
                sells=44,
                good_reviews=40,
                seller_id=10001,
                seller_name="Gamesfor_Xbox",
                info="Official 25-digit Xbox key. Activate via Argentina VPN.",
            ),
            2002: make_digiseller_detail(
                product_id=2002,
                name="Warhammer 40000 Space Marine 2 Xbox Series X|S Key US",
                price_usd="19.30",
                sells=28,
                good_reviews=25,
                seller_id=10002,
                seller_name="USKeyStore",
                info="25-digit US Xbox key. No VPN required.",
            ),
            2003: make_digiseller_detail(
                product_id=2003,
                name="Warhammer 40,000: Space Marine 2 Xbox Key Global",
                price_usd="20.38",
                sells=15,
                good_reviews=12,
                seller_id=10003,
                seller_name="GlobalKeys",
                info="25-digit Xbox digital key. Global activation.",
            ),
        }

        fetched_ids: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path.endswith("/api/suggest.ashx"):
                return httpx.Response(200, json=[])
            if path.endswith("/cataloguer/front/products"):
                return httpx.Response(200, json=make_cataloguer_payload(search_payload["products"]))
            if path.endswith("/api/products/list2"):
                ids = json.loads(request.content).get("ids", [])
                return httpx.Response(200, json=make_list2_payload(detail_map, ids))
            if "/api/products/" in path and path.endswith("/data"):
                pid = int(path.split("/")[-2])
                fetched_ids.append(pid)
                if pid not in detail_map:
                    raise AssertionError(f"Should not fetch rejected listing {pid}")
                return httpx.Response(200, json=detail_map[pid])
            raise AssertionError(f"Unexpected URL: {request.url}")

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            analyzer = PlatiAnalyzer(client, min_delay_s=0.0, base_backoff_s=0.0)
            results = await analyzer.find_key_competitors(
                "Warhammer 40,000: Space Marine 2", edition="Standard"
            )

        assert set(fetched_ids) == {2001, 2002, 2003}
        assert len(results) == 3
        assert [r.product_id for r in results] == [2001, 2002, 2003]
        assert [r.price_usd for r in results] == [
            Decimal("16.90"),
            Decimal("19.30"),
            Decimal("20.38"),
        ]
        assert results[0].seller_name == "Gamesfor_Xbox"
        assert results[0].sales_count == 44

    def test_edition_mismatch_strictly_rejected(self):
        # Standard game vs Ultimate listing -> REJECT
        ok_std_vs_ult, reason1 = is_valid_xbox_key_listing(
            xbox_title="Elden Ring",
            xbox_edition="Standard",
            listing_title="Elden Ring Ultimate Edition Xbox Series X|S Key",
            listing_description="25 digit key",
        )
        assert ok_std_vs_ult is False
        assert reason1 == "edition_mismatch"

        # Ultimate game vs Standard listing -> REJECT
        ok_ult_vs_std, reason2 = is_valid_xbox_key_listing(
            xbox_title="Cyberpunk 2077: Ultimate Edition",
            xbox_edition="Ultimate",
            listing_title="Cyberpunk 2077 Xbox Series X|S Key",
            listing_description="25 digit key",
        )
        assert ok_ult_vs_std is False
        assert reason2 == "edition_mismatch"

        # Deluxe game vs Ultimate listing -> REJECT
        ok_dlx_vs_ult, _ = is_valid_xbox_key_listing(
            xbox_title="Hogwarts Legacy: Digital Deluxe Edition",
            xbox_edition="Deluxe",
            listing_title="Hogwarts Legacy Ultimate Edition Xbox Key",
            listing_description="25 digit key",
        )
        assert ok_dlx_vs_ult is False

        # Deluxe game vs Deluxe listing -> KEEP
        ok_dlx_match, _ = is_valid_xbox_key_listing(
            xbox_title="Hogwarts Legacy: Digital Deluxe Edition",
            xbox_edition="Deluxe",
            listing_title="Hogwarts Legacy Deluxe Edition Xbox Series X|S Key (US)",
            listing_description="25-digit key",
        )
        assert ok_dlx_match is True

        # Multi-edition ambiguous listing -> REJECT
        ok_multi, _ = is_valid_xbox_key_listing(
            xbox_title="Forza Horizon 5",
            xbox_edition="Standard",
            listing_title="Forza Horizon 5 Standard / Deluxe / Ultimate Xbox Key",
            listing_description="25 digit key",
        )
        assert ok_multi is False

    @pytest.mark.asyncio
    async def test_search_and_rank_top_5_competitors(self):
        search_payload = {
            "retval": 0,
            "products": [
                {"id": 1001, "name": "Elden Ring Покупка на аккаунт Турция", "id_seller": 11, "price_usd": "10.00"},
                # NOTE: Argentina VPN keys are now ACCEPTED (see test_vpn_argentina_key_ranked_number_one_ahead_of_us_key).
                # Using a P2/rent listing here instead (still properly pre-filtered by _STRICT_TITLE_REJECT_RE).
                {"id": 1002, "name": "Elden Ring Xbox P2 Rent Offline", "id_seller": 12, "price_usd": "11.00"},
                {"id": 1003, "name": "Elden Ring Shared Account", "id_seller": 13, "price_usd": "12.00"},
                {"id": 1004, "name": "Elden Ring Deluxe Edition Xbox Series X|S Key", "id_seller": 14, "price_usd": "13.00"},
                {"id": 1005, "name": "Elden Ring Xbox Series X|S Key (US)", "id_seller": 15, "price_usd": "42.50"},
                {"id": 1006, "name": "Elden Ring Xbox One / Series X|S Ключ 25 US", "id_seller": 16, "price_usd": "38.90"},
                {"id": 1007, "name": "Elden Ring Xbox Series X|S Key", "id_seller": 17, "price_usd": "15.00"},  # sneaky desc
                {"id": 1008, "name": "Elden Ring Xbox Series X|S Digital Key Global", "id_seller": 18, "price_usd": "41.00"},
                {"id": 1009, "name": "Elden Ring Xbox Series X|S Key US", "id_seller": 19, "price_usd": "39.50"},
                {"id": 1010, "name": "Elden Ring Xbox Series X|S Key USA", "id_seller": 20, "price_usd": "44.00"},
                {"id": 1011, "name": "Elden Ring Xbox Series X|S Key (25)", "id_seller": 21, "price_usd": "46.00"},
            ],
        }

        detail_map = {
            1005: make_digiseller_detail(
                product_id=1005,
                name="Elden Ring Xbox Series X|S Key (US)",
                price_usd="42.50",
                sells=14,
                good_reviews=12,
                seller_name="SellerA",
            ),
            1006: make_digiseller_detail(
                product_id=1006,
                name="Elden Ring Xbox One / Series X|S Ключ 25 US",
                price_usd="38.90",
                sells=40,
                good_reviews=39,
                seller_name="SellerB",
            ),
            # Title looked fine, but /data description reveals account activation!
            1007: make_digiseller_detail(
                product_id=1007,
                name="Elden Ring Xbox Series X|S Key",
                price_usd="15.00",
                sells=100,
                info="Покупка на ваш аккаунт через Аргентину!",
                seller_name="SneakySeller",
            ),
            1008: make_digiseller_detail(
                product_id=1008,
                name="Elden Ring Xbox Series X|S Digital Key Global",
                price_usd="41.00",
                sells=9,
                good_reviews=8,
                seller_name="SellerC",
            ),
            1009: make_digiseller_detail(
                product_id=1009,
                name="Elden Ring Xbox Series X|S Key US",
                price_usd="39.50",
                sells=25,
                good_reviews=25,
                seller_name="SellerD",
            ),
            1010: make_digiseller_detail(
                product_id=1010,
                name="Elden Ring Xbox Series X|S Key USA",
                price_usd="44.00",
                sells=5,
                good_reviews=5,
                seller_name="SellerE",
            ),
            1011: make_digiseller_detail(
                product_id=1011,
                name="Elden Ring Xbox Series X|S Key (25)",
                price_usd="46.00",
                sells=3,
                good_reviews=3,
                seller_name="SellerF",
            ),
        }

        fetched_ids: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path.endswith("/api/suggest.ashx"):
                return httpx.Response(200, json=[])
            if path.endswith("/cataloguer/front/products"):
                return httpx.Response(200, json=make_cataloguer_payload(search_payload["products"]))
            if path.endswith("/api/products/list2"):
                # Simulate list2 missing descriptions (or fallback) so /data checks detail_map[1007]
                return httpx.Response(200, json=[])
            if "/api/products/" in path and path.endswith("/data"):
                pid = int(path.split("/")[-2])
                fetched_ids.append(pid)
                return httpx.Response(200, json=detail_map[pid])
            raise AssertionError(f"Unexpected path: {path}")

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            analyzer = PlatiAnalyzer(client, min_delay_s=0.0, base_backoff_s=0.0)
            results = await analyzer.find_key_competitors("Elden Ring", edition="Standard")

        # Account/Shared/Wrong-Edition skipped before /data; early_exit_target=5 fetches remaining candidates
        assert 1001 not in fetched_ids and 1002 not in fetched_ids and 1003 not in fetched_ids and 1004 not in fetched_ids
        assert 1007 in fetched_ids
        assert len(results) == 5
        assert [r.product_id for r in results[:3]] == [1006, 1009, 1008]
        assert [r.price_usd for r in results[:3]] == [
            Decimal("38.90"),
            Decimal("39.50"),
            Decimal("41.00"),
        ]
        assert results[0].seller_name == "SellerB"
        assert results[0].sales_count == 40
        assert results[0].positive_reviews == 39

    def test_parse_wrapped_digiseller_response_with_statistics_sales_and_nested_prices(self):
        """Verify parsing and filtering against real Digiseller 5957900.json & 5997931.json schemas."""
        real_info_5957900 = (
            "<attention><delivery>Instant delivery of the license key after payment</delivery>"
            "<delivery>After payment, you will immediately receive the OFFICIAL key: "
            "Grand Theft Auto VI Ultimate Edition for XBOX SERIES XS. "
            "The game is forever associated with your Microsoft account. "
            "If necessary, you can use the key activation service to your account "
            "https://www.plati.market/itm/3398627</delivery></attention>"
        )
        payload_5957900 = make_digiseller_detail(
            product_id=5957900,
            name="Grand Theft Auto VI Ultimate Edition XBOX SERIES XS KEY NOW",
            price_usd="87.7",
            sells=1290,
            good_reviews=156,
            seller_id=278387,
            seller_name="LMAO_94",
            info=real_info_5957900,
            category_id=0,
            section_id=20884,
        )
        parsed = parse_product_data_payload(payload_5957900)
        assert parsed is not None
        assert parsed["product_id"] == 5957900
        assert parsed["price_usd"] == Decimal("87.70")
        assert parsed["sales_count"] == 1290
        assert parsed["positive_reviews"] == 156
        assert parsed["seller_name"] == "LMAO_94"
        assert parsed["seller_id"] == 278387
        assert parsed["category_id"] == 0
        assert parsed["section_id"] == 20884

        ok_5957900, reason = is_valid_xbox_key_listing(
            xbox_title="Grand Theft Auto VI Ultimate Edition",
            xbox_edition="Ultimate",
            listing_title=parsed["title"],
            listing_description=parsed["description"],
            seller_id=parsed["seller_id"],
        )
        assert ok_5957900 is True, reason

        payload_5997931 = make_digiseller_detail(
            product_id=5997931,
            name="EA SPORTS FC™ 27 Standard Edition XBOX ONE|SERIES XS KEY NOW",
            price_usd="32.0",
            sells=706,
            good_reviews=83,
            seller_id=278387,
            seller_name="LMAO_94",
            info=real_info_5957900.replace("Grand Theft Auto VI Ultimate Edition", "EA SPORTS FC™ 27"),
            category_id=0,
            section_id=21794,
        )
        parsed2 = parse_product_data_payload(payload_5997931)
        assert parsed2 is not None
        assert parsed2["price_usd"] == Decimal("32.00")
        assert parsed2["sales_count"] == 706
        assert parsed2["section_id"] == 21794
        ok_5997931, reason2 = is_valid_xbox_key_listing(
            xbox_title="EA SPORTS FC™ 27",
            xbox_edition="Standard",
            listing_title=parsed2["title"],
            listing_description=parsed2["description"],
            seller_id=parsed2["seller_id"],
        )
        assert ok_5997931 is True, reason2


# ============================================================
#  Section 3: ScannerService (Expiry Guard & Opportunity Logic)
# ============================================================


class TestScannerService:
    @pytest.mark.asyncio
    async def test_expiry_guard_flags_listing_2h_before_sale_end(self, db):
        """
        Sale expiry guard MUST flag an active listing 30m before sale_end_at
        (inside SALE_EXPIRY_SHUTOFF_MINUTES=45), while leaving a 2-hour listing alone.
        """
        now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)
        ends_in_30m = (now + timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        ends_in_2h = (now + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")

        async with db() as session:
            # Existing active games & listings
            session.add_all(
                [
                    XboxGame(
                        product_id="9NEXPIRING2H",
                        title="Expiring Game",
                        edition="Standard",
                        us_list_price_usd=59.99,
                        us_sale_price_usd=19.99,
                        is_on_sale=True,
                        sale_end_at=now + timedelta(minutes=30),
                    ),
                    XboxGame(
                        product_id="9NSAFE6HOURS",
                        title="Safe Sale Game",
                        edition="Standard",
                        us_list_price_usd=59.99,
                        us_sale_price_usd=19.99,
                        is_on_sale=True,
                        sale_end_at=now + timedelta(hours=2),
                    ),
                    XboxGame(
                        product_id="9NPRICERISE1",
                        title="Price Increased Game",
                        edition="Standard",
                        us_list_price_usd=59.99,
                        us_sale_price_usd=29.99,
                        is_on_sale=True,
                        sale_end_at=now + timedelta(hours=24),
                    ),
                ]
            )
            await session.flush()

            session.add_all(
                [
                    DigisellerListing(
                        digiseller_product_id=50001,
                        xbox_product_id="9NEXPIRING2H",
                        current_price_usd=25.00,  # Profitable, but expires in 2h!
                        is_active=True,
                    ),
                    DigisellerListing(
                        digiseller_product_id=50002,
                        xbox_product_id="9NSAFE6HOURS",
                        current_price_usd=25.00,  # Profitable and 6h left -> safe
                        is_active=True,
                    ),
                    DigisellerListing(
                        digiseller_product_id=50003,
                        xbox_product_id="9NPRICERISE1",
                        current_price_usd=25.00,  # Price rose to 29.99 -> negative profit!
                        is_active=True,
                    ),
                ]
            )
            await session.commit()

        def handler(request: httpx.Request) -> httpx.Response:
            url_str = str(request.url)
            if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
                return httpx.Response(
                    200,
                    json={
                        "Items": [
                            {"Id": "9NEXPIRING2H"},
                            {"Id": "9NSAFE6HOURS"},
                            {"Id": "9NPRICERISE1"},
                        ]
                    },
                )
            if "xbox.com/en-US/games/browse" in url_str:
                return httpx.Response(200, json={"Items": []})
            if "displaycatalog.mp.microsoft.com" in url_str:
                return httpx.Response(
                    200,
                    json={
                        "Products": [
                            make_dc_product(
                                product_id="9NEXPIRING2H",
                                title="Expiring Game",
                                list_price=19.99,
                                msrp=59.99,
                                end_date=ends_in_30m,
                            ),
                            make_dc_product(
                                product_id="9NSAFE6HOURS",
                                title="Safe Sale Game",
                                list_price=19.99,
                                msrp=59.99,
                                end_date=ends_in_2h,
                            ),
                            make_dc_product(
                                product_id="9NPRICERISE1",
                                title="Price Increased Game",
                                list_price=29.99,
                                msrp=59.99,
                                end_date=(now + timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            ),
                        ]
                    },
                )
            if "/api/search.ashx" in url_str:
                return httpx.Response(200, json={"items": []})
            raise AssertionError(f"Unexpected URL: {url_str}")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
            service = ScannerService(
                xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
                plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
            )
            async with db() as session:
                result = await service.run_scan_cycle(session, now=now)

        flagged_ids = {alert.digiseller_product_id: alert for alert in result.listings_to_pause}
        assert 50001 in flagged_ids
        assert flagged_ids[50001].reason == "sale_expiring_soon"
        assert 50003 in flagged_ids
        assert flagged_ids[50003].reason == "profit_below_minimum"
        assert 50002 not in flagged_ids

    @pytest.mark.asyncio
    async def test_opportunity_creation_profit_threshold_and_demand(self, db):
        """
        Verify pending_approval opportunity is created ONLY when net profit >= $3.50
        and total competitor sales >= 5, and respects ignored_until / published.
        """
        now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)

        async with db() as session:
            # Active MS account with funding_rate=0.85 and enough balance ($100)
            session.add(
                MSAccount(
                    email="us_acc@live.com",
                    encrypted_password="enc",
                    encrypted_totp_secret="enc",
                    proxy_url="socks5://proxy1:1080",
                    balance_usd=100.0,
                    funding_rate=0.85,
                    gifts_sent_24h=0,
                    gifts_sent_14d=0,
                    status="active",
                )
            )
            # Pre-existing ignored game and already published game
            session.add_all(
                [
                    XboxGame(
                        product_id="9NIGNORED001",
                        title="Ignored Game",
                        edition="Standard",
                        us_list_price_usd=49.99,
                        us_sale_price_usd=10.00,
                        is_on_sale=True,
                    ),
                    XboxGame(
                        product_id="9NPUBLISHED1",
                        title="Published Game",
                        edition="Standard",
                        us_list_price_usd=49.99,
                        us_sale_price_usd=10.00,
                        is_on_sale=True,
                    ),
                ]
            )
            await session.flush()
            session.add_all(
                [
                    MarketOpportunity(
                        xbox_product_id="9NIGNORED001",
                        lowest_plati_key_price_usd=20.00,
                        suggested_sell_price_usd=19.90,
                        expected_net_profit_usd=10.40,
                        effective_funding_rate=0.85,
                        status=OpportunityStatus.ignored_until.value,
                        ignored_until=now + timedelta(hours=12),
                    ),
                    MarketOpportunity(
                        xbox_product_id="9NPUBLISHED1",
                        lowest_plati_key_price_usd=20.00,
                        suggested_sell_price_usd=19.90,
                        expected_net_profit_usd=10.40,
                        effective_funding_rate=0.85,
                        status=OpportunityStatus.published.value,
                    ),
                ]
            )
            await session.commit()

        # Math check with rate=0.85, fee=5%, MIN_NET_PROFIT=3.50:
        # 1) Profitable Game: Xbox cost = $10.00 (cost_to_us = $8.50)
        #    Lowest Plati key = $13.00 -> target = $12.90 -> fees = $0.645
        #    Net profit = 12.90 - 8.50 - 0.645 = $3.755 -> $3.76 >= $3.50 (PASS!)
        # 2) Thin Margin Game: Xbox cost = $10.00 (cost_to_us = $8.50)
        #    Lowest Plati key = $12.60 -> target = $12.50 -> fees = $0.625
        #    Net profit = 12.50 - 8.50 - 0.625 = $3.375 -> $3.38 < $3.50 (REJECT!)
        # 3) Illiquid Game: Xbox cost = $10.00, lowest Plati key = $25.00, sales = 2 < 5 (REJECT!)

        def handler(request: httpx.Request) -> httpx.Response:
            url_str = str(request.url)
            parsed = urlparse(url_str)
            qs = parse_qs(parsed.query)

            if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
                return httpx.Response(
                    200,
                    json={
                        "Items": [
                            {"Id": "9NPROFIT0001"},
                            {"Id": "9NTHIN000001"},
                            {"Id": "9NILLIQUID01"},
                            {"Id": "9NIGNORED001"},
                            {"Id": "9NPUBLISHED1"},
                        ]
                    },
                )
            if "xbox.com/en-US/games/browse" in url_str:
                return httpx.Response(200, json={"Items": []})
            if "displaycatalog.mp.microsoft.com" in url_str:
                end_dt = (now + timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
                return httpx.Response(
                    200,
                    json={
                        "Products": [
                            make_dc_product(
                                product_id="9NPROFIT0001",
                                title="Profitable Game",
                                list_price=10.00,
                                msrp=39.99,
                                end_date=end_dt,
                            ),
                            make_dc_product(
                                product_id="9NTHIN000001",
                                title="Thin Margin Game",
                                list_price=10.00,
                                msrp=39.99,
                                end_date=end_dt,
                            ),
                            make_dc_product(
                                product_id="9NILLIQUID01",
                                title="Illiquid Game",
                                list_price=10.00,
                                msrp=39.99,
                                end_date=end_dt,
                            ),
                            make_dc_product(
                                product_id="9NIGNORED001",
                                title="Ignored Game",
                                list_price=10.00,
                                msrp=49.99,
                                end_date=end_dt,
                            ),
                            make_dc_product(
                                product_id="9NPUBLISHED1",
                                title="Published Game",
                                list_price=10.00,
                                msrp=49.99,
                                end_date=end_dt,
                            ),
                        ]
                    },
                )
            if parsed.path.endswith("/api/suggest.ashx"):
                return httpx.Response(200, json=[])
            if parsed.path.endswith("/cataloguer/front/products"):
                query = qs.get("productName", [""])[0]
                if "Profitable Game" in query:
                    return httpx.Response(
                        200,
                        json=make_cataloguer_payload(
                            [{"id": 2001, "name": "Profitable Game Xbox Series X|S Key", "id_seller": 99, "price_usd": "13.00"}]
                        ),
                    )
                if "Thin Margin Game" in query:
                    return httpx.Response(
                        200,
                        json=make_cataloguer_payload(
                            [{"id": 2002, "name": "Thin Margin Game Xbox Series X|S Key", "id_seller": 99, "price_usd": "12.60"}]
                        ),
                    )
                if "Illiquid Game" in query:
                    return httpx.Response(
                        200,
                        json=make_cataloguer_payload(
                            [{"id": 2003, "name": "Illiquid Game Xbox Series X|S Key", "id_seller": 99, "price_usd": "25.00"}]
                        ),
                    )
                raise AssertionError(f"Ignored/Published game should not have been searched: {query}")
            if parsed.path.endswith("/api/products/list2"):
                return httpx.Response(200, json=[])

            if "/api/products/2001/data" in parsed.path:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=2001,
                        name="Profitable Game Xbox Series X|S Key",
                        price_usd="13.00",
                        sells=12,
                    ),
                )
            if "/api/products/2002/data" in parsed.path:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=2002,
                        name="Thin Margin Game Xbox Series X|S Key",
                        price_usd="12.60",
                        sells=25,
                    ),
                )
            if "/api/products/2003/data" in parsed.path:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=2003,
                        name="Illiquid Game Xbox Series X|S Key",
                        price_usd="25.00",
                        sells=2,
                    ),
                )
            raise AssertionError(f"Unexpected URL: {url_str}")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
            service = ScannerService(
                xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
                plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
                min_competitor_sales=5,
            )
            async with db() as session:
                result = await service.run_scan_cycle(session, now=now)
                await session.commit()

                all_opps = (
                    await session.execute(
                        select(MarketOpportunity).where(
                            MarketOpportunity.status == OpportunityStatus.pending_approval.value
                        )
                    )
                ).scalars().all()

        assert result.games_upserted == 5
        assert len(result.opportunities) == 1
        assert len(all_opps) == 1

        opp = all_opps[0]
        assert opp.xbox_product_id == "9NPROFIT0001"
        assert opp.lowest_plati_key_price_usd == pytest.approx(13.00)
        assert opp.suggested_sell_price_usd == pytest.approx(12.90)
        assert opp.expected_net_profit_usd == pytest.approx(3.76)
        assert opp.effective_funding_rate == pytest.approx(0.85)
        assert opp.competitor_sales_count == 12

    @pytest.mark.asyncio
    async def test_panic_stop_aborts_scan_cycle(self, db):
        async with db() as session:
            session.add(SystemSetting(key="PANIC_STOP", value="true"))
            await session.commit()

        def fail_if_called(request: httpx.Request) -> httpx.Response:
            raise AssertionError("HTTP should not be called during PANIC_STOP")

        async with httpx.AsyncClient(transport=httpx.MockTransport(fail_if_called)) as http_client:
            service = ScannerService(
                xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
                plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
            )
            async with db() as session:
                result = await service.run_scan_cycle(session)

        assert result.panic_stopped is True
        assert result.games_scanned == 0
        assert result.opportunities == []

    def test_effective_funding_rate_conservative_max_and_fallback(self):
        acc1 = MSAccount(
            email="a@live.com",
            encrypted_password="p",
            encrypted_totp_secret="t",
            proxy_url="p1",
            balance_usd=50.0,
            funding_rate=0.82,
            gifts_sent_24h=0,
            gifts_sent_14d=0,
            status="active",
        )
        acc2 = MSAccount(
            email="b@live.com",
            encrypted_password="p",
            encrypted_totp_secret="t",
            proxy_url="p2",
            balance_usd=100.0,
            funding_rate=0.88,
            gifts_sent_24h=0,
            gifts_sent_14d=0,
            status="active",
        )
        # For $40 order, both qualify -> conservative max picks 0.88
        assert compute_effective_funding_rate([acc1, acc2], Decimal("40.00")) == Decimal("0.88")
        # For $80 order, only acc2 qualifies -> 0.88
        assert compute_effective_funding_rate([acc1, acc2], Decimal("80.00")) == Decimal("0.88")
        # For $200 order, neither qualifies -> fallback to DEFAULT_FUNDING_RATE (0.85)
        assert compute_effective_funding_rate([acc1, acc2], Decimal("200.00")) == Decimal("0.85")
        # Weighted avg for $40 order: (50*0.82 + 100*0.88)/150 = 129/150 = 0.86
        assert (
            compute_effective_funding_rate(
                [acc1, acc2], Decimal("40.00"), strategy="weighted_avg"
            )
            == Decimal("0.8600")
        )

    @pytest.mark.asyncio
    async def test_updates_existing_pending_opportunity_without_duplicating(self, db):
        """Re-scanning a game already in pending_approval updates its prices instead of inserting a duplicate."""
        now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)

        async with db() as session:
            session.add(
                XboxGame(
                    product_id="9NUPDATE0001",
                    title="Updatable Game",
                    edition="Standard",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                )
            )
            await session.flush()
            session.add(
                MarketOpportunity(
                    xbox_product_id="9NUPDATE0001",
                    lowest_plati_key_price_usd=25.00,
                    competitor_product_id="3001",
                    competitor_sales_count=10,
                    suggested_sell_price_usd=24.90,
                    expected_net_profit_usd=10.90,
                    effective_funding_rate=0.85,
                    status=OpportunityStatus.pending_approval.value,
                )
            )
            await session.commit()

        def handler(request: httpx.Request) -> httpx.Response:
            url_str = str(request.url)
            if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
                return httpx.Response(200, json={"Items": [{"Id": "9NUPDATE0001"}]})
            if "xbox.com/en-US/games/browse" in url_str:
                return httpx.Response(200, json={"Items": []})
            if "displaycatalog.mp.microsoft.com" in url_str:
                return httpx.Response(
                    200,
                    json={
                        "Products": [
                            make_dc_product(
                                product_id="9NUPDATE0001",
                                title="Updatable Game",
                                list_price=12.00,
                                msrp=49.99,
                                end_date=(now + timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            )
                        ]
                    },
                )
            if "/api/suggest.ashx" in url_str:
                return httpx.Response(200, json=[])
            if "/cataloguer/front/products" in url_str:
                return httpx.Response(
                    200,
                    json=make_cataloguer_payload(
                        [{"id": 3002, "name": "Updatable Game Xbox Series X|S Key", "id_seller": 55, "price_usd": "22.00"}]
                    ),
                )
            if "/api/products/list2" in url_str:
                return httpx.Response(200, json=[])
            if "/api/products/3002/data" in url_str:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=3002,
                        name="Updatable Game Xbox Series X|S Key",
                        price_usd="22.00",
                        sells=18,
                    ),
                )
            raise AssertionError(f"Unexpected URL: {url_str}")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
            service = ScannerService(
                xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
                plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
            )
            async with db() as session:
                await service.run_scan_cycle(session, now=now)
                await session.commit()

                opps = (
                    await session.execute(
                        select(MarketOpportunity).where(
                            MarketOpportunity.xbox_product_id == "9NUPDATE0001"
                        )
                    )
                ).scalars().all()

        assert len(opps) == 1
        assert opps[0].lowest_plati_key_price_usd == pytest.approx(22.00)
        assert opps[0].suggested_sell_price_usd == pytest.approx(21.90)
        assert opps[0].competitor_product_id == "3002"
        assert opps[0].competitor_sales_count == 18
        # 21.90 - 12.00*0.85 - 21.90*0.05 = 21.90 - 10.20 - 1.095 = 10.605 -> 10.61
        assert opps[0].expected_net_profit_usd == pytest.approx(10.61)


async def test_plati_analyzer_presorts_cheapest_above_30_strips_standard_and_filters_oos_own_seller(
    monkeypatch,
):
    from decimal import Decimal
    from src.core.config import settings

    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 999999)
    captured_params: list[dict] = []
    fetched_detail_ids: list[int] = []

    # 35 expensive high-sales listings first, then cheap out-of-stock (is_available=0),
    # own seller listing (id_seller=999999), and finally the real cheapest valid key (#4001 @ $7.50)
    search_products = [
        {
            "id": 3100 + i,
            "name": f"Halo Infinite Xbox Key",
            "id_seller": 100 + i,
            "price_usd": f"{25.00 + i:.2f}",
            "is_available": 1,
        }
        for i in range(35)
    ]
    search_products.append(
        {
            "id": 4099,
            "name": "Halo Infinite Xbox Key",
            "id_seller": 201,
            "price_usd": "4.00",
            "is_available": 0,  # out of stock in search payload
        }
    )
    search_products.append(
        {
            "id": 4098,
            "name": "Halo Infinite Xbox Key",
            "id_seller": 999999,  # own listing
            "price_usd": "5.00",
            "is_available": 1,
        }
    )
    search_products.append(
        {
            "id": 4001,
            "name": "Halo Infinite Xbox Key",
            "id_seller": 202,
            "price_usd": "7.50",
            "is_available": 1,
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        parsed = urlparse(url_str)
        if parsed.path.endswith("/api/suggest.ashx"):
            return httpx.Response(200, json=[])
        if parsed.path.endswith("/cataloguer/front/products"):
            captured_params.append(dict(request.url.params))
            # Include 4099 out-of-stock at $4.00 via cataloguer item + list2 returning is_available=0
            items_payload = make_cataloguer_payload([p for p in search_products if p["id"] != 4099])
            items_payload["content"]["items"].append(
                {
                    "product_id": 4099,
                    "name": [{"locale": "en-US", "value": "Halo Infinite Xbox Key"}],
                    "price": 4.00,
                    "currency": "USD",
                    "total_sales": 10,
                    "seller_id": 201,
                    "seller_name": "OOSSeller",
                }
            )
            return httpx.Response(200, json=items_payload)
        if parsed.path.endswith("/api/products/list2"):
            req_ids = json.loads(request.content).get("ids", [])
            rows = []
            for pid in req_ids:
                if pid == 4099:
                    rows.append({"id": 4099, "id_seller": 201, "name": "Halo Infinite Xbox Key", "price_usd": 4.00, "in_stock": 0})
                elif pid == 4001:
                    rows.append({"id": 4001, "id_seller": 202, "name": "Halo Infinite Xbox Series X|S Key", "info": "25-digit key", "price_usd": 7.50, "in_stock": 1})
                else:
                    idx = pid - 3100
                    rows.append({"id": pid, "id_seller": 100 + idx, "name": "Halo Infinite Xbox Series X|S Key", "info": "25-digit key", "price_usd": 25.0 + idx, "in_stock": 1})
            return httpx.Response(200, json=rows)
        if "/api/products/" in url_str and "/data" in url_str:
            pid = int(url_str.split("/api/products/")[1].split("/data")[0])
            fetched_detail_ids.append(pid)
            if pid == 4001:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=4001,
                        name="Halo Infinite Xbox Series X|S Key",
                        price_usd="7.50",
                        sells=12,
                        seller_id=202,
                    ),
                )
            idx = pid - 3100
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=pid,
                    name="Halo Infinite Xbox Series X|S Key",
                    price_usd=f"{25.00 + idx:.2f}",
                    sells=500 - idx,
                    seller_id=100 + idx,
                ),
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        analyzer = PlatiAnalyzer(http_client, min_delay_s=0.0)
        assert analyzer._max_detail_fetches == 12
        listings = await analyzer.find_key_competitors("Halo Infinite Standard Edition", edition="Standard Edition")

    assert len(captured_params) == 1
    assert captured_params[0]["productName"] == "Halo Infinite"
    assert captured_params[0]["sortBy"] == "price-asc"
    assert captured_params[0]["attributes[]"] == "37799-80935"
    assert "standard" not in captured_params[0]["productName"].lower()
    assert "xbox" not in captured_params[0]["productName"].lower()
    # Own seller & OOS must be excluded before detail hydration; cheapest valid #4001 MUST be fetched first
    assert 4099 not in fetched_detail_ids
    assert 4098 not in fetched_detail_ids
    assert fetched_detail_ids[0] == 4001
    assert len(fetched_detail_ids) == 5
    assert listings
    assert listings[0].product_id == 4001
    assert listings[0].price_usd == Decimal("7.50")


# ============================================================
#  Section 4: SQLite WAL Locking & Concurrent /scan Guard
# ============================================================


@pytest.mark.asyncio
async def test_sqlite_wal_pragmas_and_no_write_lock_held_during_http_fetches(
    tmp_path, monkeypatch
):
    """
    Verify SQLite engine timeout/WAL pragmas AND confirm ScannerService completes
    all external HTTP fetches (xbox_catalog + plati_analyzer) BEFORE acquiring
    a SQLite write lock, so concurrent DB writers never hit 'database is locked'.
    """
    from sqlalchemy import event
    from src.db.session import _build_engine_kwargs, _sqlite_pragmas

    sqlite_kwargs, is_sqlite = _build_engine_kwargs("sqlite+aiosqlite:///wal_test.db")
    assert is_sqlite is True
    assert sqlite_kwargs["connect_args"].get("timeout") == 30

    db_file = tmp_path / "concurrent_scan.db"
    db_url = f"sqlite+aiosqlite:///{db_file}"
    monkeypatch.setattr(settings, "DATABASE_URL", db_url)

    engine = create_async_engine(
        db_url,
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    event.listen(engine.sync_engine, "connect", _sqlite_pragmas)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        jm = (await conn.exec_driver_sql("PRAGMA journal_mode;")).scalar()
        bt = (await conn.exec_driver_sql("PRAGMA busy_timeout;")).scalar()
        sync_mode = (await conn.exec_driver_sql("PRAGMA synchronous;")).scalar()
        assert str(jm).lower() == "wal"
        assert int(bt) == 30000
        assert int(sync_mode) == 1  # NORMAL

    session_factory = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    # Separate engine with ultra-short 0.05s timeout: if ScannerService held a write
    # lock during HTTP fetches, this concurrent writer would immediately fail with
    # sqlite3.OperationalError: database is locked!
    concurrent_engine = create_async_engine(
        db_url,
        future=True,
        connect_args={"check_same_thread": False, "timeout": 0.05},
    )
    event.listen(concurrent_engine.sync_engine, "connect", _sqlite_pragmas)
    concurrent_factory = async_sessionmaker(
        bind=concurrent_engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    concurrent_writes_during_http = 0

    class ConcurrentWriterPlatiAnalyzer(PlatiAnalyzer):
        async def find_key_competitors(self, title: str, **kwargs: Any):  # type: ignore[override]
            nonlocal concurrent_writes_during_http
            async with concurrent_factory() as other_session:
                other_session.add(
                    SystemSetting(key="CONCURRENT_DURING_PLATI_HTTP", value="ok")
                )
                await other_session.commit()
            concurrent_writes_during_http += 1
            return await super().find_key_competitors(title, **kwargs)

    now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
            return httpx.Response(200, json={"Items": [{"Id": "9NLOCKTEST01"}]})
        if "xbox.com/en-US/games/browse" in url_str:
            return httpx.Response(200, json={"Items": []})
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(
                200,
                json={
                    "Products": [
                        make_dc_product(
                            product_id="9NLOCKTEST01",
                            title="Lock Free Game",
                            list_price=10.00,
                            msrp=39.99,
                            end_date=(now + timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        )
                    ]
                },
            )
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(
                200,
                json=make_cataloguer_payload(
                    [{"id": 7001, "name": "Lock Free Game Xbox Series X|S Key", "id_seller": 55, "price_usd": "15.00"}]
                ),
            )
        if "/api/products/list2" in url_str:
            return httpx.Response(200, json=[])
        if "/api/products/7001/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=7001,
                    name="Lock Free Game Xbox Series X|S Key",
                    price_usd="15.00",
                    sells=15,
                ),
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        service = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=ConcurrentWriterPlatiAnalyzer(http_client, min_delay_s=0.0),
            min_competitor_sales=5,
        )
        async with session_factory() as session:
            result = await service.run_scan_cycle(session, now=now)
            await session.commit()

    assert concurrent_writes_during_http == 1
    assert result.games_upserted == 1
    assert len(result.opportunities) == 1

    async with session_factory() as session:
        marker = await session.get(SystemSetting, "CONCURRENT_DURING_PLATI_HTTP")
        assert marker is not None and marker.value == "ok"

    await concurrent_engine.dispose()
    await engine.dispose()


@pytest.mark.asyncio
async def test_concurrent_scan_lock_prevents_overlapping_scans_and_db_writes(tmp_path):
    """
    Verify self-healing DB lease ``SCAN_LOCK_UNTIL``:
      1. Concurrent `/scan` requests immediately receive the Arabic busy notice
         without starting an overlapping scan, while the active `/scan` sends
         immediate progress feedback first and clears ``SCAN_LOCK_UNTIL`` in ``finally:``.
      2. Concurrent `ScannerService.run_scan_cycle` calls serialize cleanly via
         ``SCAN_LOCK_UNTIL`` without overlapping external HTTP or DB writes.
    """
    import asyncio
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from src.modules.market_scanner.scanner_service import (
        SCAN_LOCK_BUSY_MESSAGE,
        SCAN_LOCK_KEY,
        ScanResult,
        _parse_scan_lock_until,
    )
    from src.modules.telegram_bot.handlers import cmd_scan

    db_file = tmp_path / "scan_concurrent_cmd.db"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory():
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    started_event = asyncio.Event()
    release_event = asyncio.Event()
    run_count = 0

    class BlockingScanner:
        async def run_scan_cycle(self, session):
            nonlocal run_count
            run_count += 1
            started_event.set()
            await release_event.wait()
            return ScanResult(games_scanned=3, games_upserted=3)

        async def aclose(self):
            return None

    msg1_replies: list[str] = []
    msg2_replies: list[str] = []

    async def _ans1(text: str, **_: Any):
        msg1_replies.append(text)

    async def _ans2(text: str, **_: Any):
        msg2_replies.append(text)

    msg1 = SimpleNamespace(chat=SimpleNamespace(id=123), bot=None, answer=AsyncMock(side_effect=_ans1))
    msg2 = SimpleNamespace(chat=SimpleNamespace(id=123), bot=None, answer=AsyncMock(side_effect=_ans2))

    task1 = asyncio.create_task(
        cmd_scan(msg1, session_factory=session_factory, scanner_service=BlockingScanner())  # type: ignore[arg-type]
    )
    await started_event.wait()

    # Lease must be persisted in SystemSetting("SCAN_LOCK_UNTIL") before HTTP scan runs
    async with session_factory() as session:
        lock_row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert lock_row is not None
        parsed_until = _parse_scan_lock_until(lock_row.value)
        assert parsed_until is not None and parsed_until > datetime.now(tz=timezone.utc)

    # Second /scan while first is running MUST immediately reply busy and skip running
    await cmd_scan(msg2, session_factory=session_factory, scanner_service=BlockingScanner())  # type: ignore[arg-type]
    assert msg2_replies == [SCAN_LOCK_BUSY_MESSAGE]
    assert run_count == 1

    release_event.set()
    await task1

    # Lease cleared in finally: and immediate feedback sent before completion summary
    async with session_factory() as session:
        lock_row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert lock_row is not None and lock_row.value == ""

    assert msg1_replies[0] == "🔍 جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)..."
    assert any("Market Scan Complete" in r and "Elapsed:" in r for r in msg1_replies)

    # Also test two direct ScannerService.run_scan_cycle calls racing concurrently
    overlap_counter = 0
    max_overlap = 0

    class RacingCatalog(XboxCatalogClient):
        async def fetch_deals_and_top_games(  # type: ignore[override]
            self, deals_only: bool = False, max_items: int = 60
        ):
            nonlocal overlap_counter, max_overlap
            overlap_counter += 1
            max_overlap = max(max_overlap, overlap_counter)
            await asyncio.sleep(0.05)
            overlap_counter -= 1
            return []

    async with httpx.AsyncClient() as http_client:
        svc = ScannerService(
            xbox_catalog=RacingCatalog(http_client, min_delay_s=0.0),
            plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
        )

        async def _direct_run():
            async with session_factory() as s:
                return await svc.run_scan_cycle(s)

        r1, r2 = await asyncio.gather(_direct_run(), _direct_run())

    assert max_overlap == 1
    assert {r1.busy, r2.busy} == {False, True}
    assert r1.games_scanned == 0 and r2.games_scanned == 0
    async with session_factory() as session:
        lock_row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert lock_row is not None and lock_row.value == ""
    await engine.dispose()


@pytest.mark.asyncio
async def test_scan_lease_self_heals_after_expiry_and_clears_on_timeout(
    tmp_path, monkeypatch
):
    """
    Verify:
      1. Expired ``SCAN_LOCK_UNTIL`` leases (e.g. after a Vercel 60s kill) self-heal
         automatically on the next `/scan` and `/api/cron/scan` invocation.
      2. Active ``SCAN_LOCK_UNTIL`` causes `/api/cron/scan` to return ``status="busy"``
         immediately without running a scan.
      3. ``asyncio.TimeoutError`` inside `/scan` releases ``SCAN_LOCK_UNTIL`` cleanly in ``finally:``.
    """
    import asyncio
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock
    from httpx import ASGITransport
    from src.modules.fulfillment_portal.main import create_app
    from src.modules.market_scanner import scanner_service as scanner_mod
    from src.modules.market_scanner.scanner_service import (
        SCAN_LOCK_BUSY_MESSAGE,
        SCAN_LOCK_KEY,
        ScanResult,
    )
    from src.modules.telegram_bot import handlers as handlers_mod

    monkeypatch.setattr(settings, "CRON_SECRET", "cron-lease-secret")
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 987654321)

    db_file = tmp_path / "scan_lease_heal.db"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory():
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    # 1. Seed an EXPIRED lease (simulating a killed serverless function)
    expired_ts = (datetime.now(tz=timezone.utc) - timedelta(seconds=10)).isoformat()
    async with session_factory() as session:
        session.add(SystemSetting(key=SCAN_LOCK_KEY, value=expired_ts))

    replies: list[str] = []

    async def _ans(text: str, **_: Any):
        replies.append(text)

    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(
        return_value=ScanResult(games_scanned=4, games_upserted=4)
    )
    msg = SimpleNamespace(chat=SimpleNamespace(id=987654321), bot=None, answer=AsyncMock(side_effect=_ans))

    await handlers_mod.cmd_scan(msg, session_factory=session_factory, scanner_service=mock_scanner)  # type: ignore[arg-type]
    mock_scanner.run_scan_cycle.assert_awaited_once()
    assert replies[0] == "🔍 جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)..."
    assert any("Market Scan Complete" in r and "Elapsed:" in r for r in replies)

    async with session_factory() as session:
        lock_row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert lock_row is not None and lock_row.value == ""

    # 2. Active future lease blocks /api/cron/scan immediately; expired lease allows /api/cron/scan
    app = create_app(
        session_factory=session_factory,
        scanner_service=mock_scanner,
        digiseller_client=MagicMock(),
        plati_analyzer=MagicMock(spec=PlatiAnalyzer),
    )
    mock_scanner.run_scan_cycle.reset_mock()

    async with session_factory() as session:
        row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert row is not None
        row.value = (datetime.now(tz=timezone.utc) + timedelta(seconds=60)).isoformat()

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        busy_resp = await client.get("/api/cron/scan?secret=cron-lease-secret")
        assert busy_resp.status_code == 200
        assert busy_resp.json()["status"] == "busy"
        assert busy_resp.json()["detail"] == SCAN_LOCK_BUSY_MESSAGE
        mock_scanner.run_scan_cycle.assert_not_awaited()

        # Expire the lease -> /api/cron/scan self-heals and runs scan
        async with session_factory() as session:
            row = await session.get(SystemSetting, SCAN_LOCK_KEY)
            assert row is not None
            row.value = (datetime.now(tz=timezone.utc) - timedelta(seconds=5)).isoformat()

        ok_resp = await client.get("/api/cron/scan?secret=cron-lease-secret")
        assert ok_resp.status_code == 200
        assert ok_resp.json()["status"] == "ok"
        assert ok_resp.json()["games_scanned"] == 4
        mock_scanner.run_scan_cycle.assert_awaited_once()

    # 3. Hard timeout clears SCAN_LOCK_UNTIL in finally:
    monkeypatch.setattr(handlers_mod, "DEFAULT_SCAN_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(scanner_mod, "DEFAULT_SCAN_TIMEOUT_SECONDS", 0.05)

    async def slow_scan(session, **_: Any):
        await asyncio.sleep(0.2)
        return ScanResult()

    slow_scanner = MagicMock(spec=ScannerService)
    slow_scanner.run_scan_cycle = AsyncMock(side_effect=slow_scan)
    timeout_replies: list[str] = []
    msg_to = SimpleNamespace(
        chat=SimpleNamespace(id=987654321),
        bot=None,
        answer=AsyncMock(side_effect=lambda text, **_: timeout_replies.append(text)),
    )

    await handlers_mod.cmd_scan(msg_to, session_factory=session_factory, scanner_service=slow_scanner)  # type: ignore[arg-type]
    assert any("timed out" in r for r in timeout_replies)
    async with session_factory() as session:
        lock_row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        assert lock_row is not None and lock_row.value == ""

    await engine.dispose()


@pytest.mark.asyncio
async def test_scan_cycle_prioritizes_discounts_respects_cooldown_and_slices_batch(db):
    """
    Verify bounded catalog scanning:
      1. Skips games checked within ``recheck_cooldown_hours`` (unchanged price),
         while still checking games with expired cooldown (> 2h) or never checked.
      2. Sorts eligible candidates by discount percentage descending and slices to
         ``max_games_per_cycle``.
      3. Leaves unchecked games unstamped so consecutive runs cover the rest of the catalog.
    """
    now = datetime.now(tz=timezone.utc) - timedelta(hours=5)

    # Pre-seed 2 games: one checked 30m ago (skipped), one checked 3h ago (re-checked)
    async with db() as session:
        session.add_all(
            [
                XboxGame(
                    product_id="9NCOOLDOWN01",
                    title="Recently Checked Game",
                    edition="Standard",
                    us_list_price_usd=100.00,
                    us_sale_price_usd=10.00,  # 90% off, but checked 30m ago -> skip!
                    is_on_sale=True,
                    last_checked_at=now - timedelta(minutes=30),
                ),
                XboxGame(
                    product_id="9NOLDCACHE01",
                    title="Stale Checked Game",
                    edition="Standard",
                    us_list_price_usd=50.00,
                    us_sale_price_usd=20.00,  # 60% off, checked 3h ago -> recheck!
                    is_on_sale=True,
                    last_checked_at=now - timedelta(hours=3),
                ),
            ]
        )
        await session.commit()

    # Catalog returns 6 eligible/cooldown games with discounts: 90% (cooldown), 80%, 70%, 60% (stale), 50%, 20%
    future_end = (now + timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    dc_products = [
        make_dc_product(product_id="9NCOOLDOWN01", title="Recently Checked Game", list_price=10.00, msrp=100.00, end_date=future_end),
        make_dc_product(product_id="9NDISC20PCT0", title="Small Discount 20", list_price=40.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NDISC50PCT0", title="Half Off 50", list_price=25.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NDISC80PCT0", title="Mega Deal 80", list_price=10.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NOLDCACHE01", title="Stale Checked Game", list_price=20.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NDISC70PCT0", title="Great Deal 70", list_price=15.00, msrp=50.00, end_date=future_end),
    ]

    xbox_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal xbox_calls
        url_str = str(request.url)
        if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
            xbox_calls += 1
            return httpx.Response(
                200,
                json={"Items": [{"Id": p["ProductId"]} for p in dc_products]},
            )
        if "xbox.com/en-US/games/browse" in url_str:
            return httpx.Response(200, json={"Items": []})
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(200, json={"Products": dc_products})
        raise AssertionError(f"Unexpected URL: {url_str}")

    checked_titles_run1: list[str] = []
    checked_titles_run2: list[str] = []

    class RecordingAnalyzer(PlatiAnalyzer):
        def __init__(self, http_client: httpx.AsyncClient, sink: list[str]) -> None:
            super().__init__(http_client, min_delay_s=0.0)
            self._sink = sink

        async def find_key_competitors(self, title: str, **_: Any):  # type: ignore[override]
            self._sink.append(title)
            return []

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        # Cycle 1: force_refresh_catalog=True, max_games_per_cycle=3 -> skips 90% (cooldown), picks 80%, 70%, 60%
        svc1 = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=RecordingAnalyzer(http_client, checked_titles_run1),
        )
        async with db() as session:
            res1 = await svc1.run_scan_cycle(
                session,
                now=now,
                max_games_per_cycle=3,
                recheck_cooldown_hours=2,
                force_refresh_catalog=True,
            )
            await session.commit()

        assert xbox_calls == 1
        assert res1.games_scanned == 6
        assert checked_titles_run1 == ["Mega Deal 80", "Great Deal 70", "Stale Checked Game"]

        # Unchecked games (50%, 20%) must remain last_checked_at=None so next cycle checks them
        async with db() as session:
            g_50 = await session.get(XboxGame, "9NDISC50PCT0")
            g_80 = await session.get(XboxGame, "9NDISC80PCT0")
            assert g_50 is not None and g_50.last_checked_at is None
            assert g_80 is not None and g_80.last_checked_at is not None

        # Cycle 2 (30 mins later): reuses 6h DB catalog cache (zero Xbox HTTP calls!) and picks 50%, 20%
        svc2 = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=RecordingAnalyzer(http_client, checked_titles_run2),
        )
        async with db() as session:
            await svc2.run_scan_cycle(
                session,
                now=now + timedelta(minutes=30),
                max_games_per_cycle=3,
                recheck_cooldown_hours=2,
            )
            await session.commit()

        assert xbox_calls == 1
        assert checked_titles_run2 == ["Half Off 50", "Small Discount 20"]


@pytest.mark.asyncio
async def test_plati_analyzer_early_exit_at_3_valid_competitors_and_fast_defaults():
    """
    Verify Option C paced defaults (`search_rows=80`, `max_detail_fetches=12`,
    `early_exit_target=5`, `max_concurrency=3`, `min_delay_s=0.25`, `max_retries=2`)
    and clean early-exit in `find_key_competitors` once `early_exit_target` valid keys
    are confirmed in ascending `price_usd` order.
    """
    async with httpx.AsyncClient() as plain_client:
        default_plati = PlatiAnalyzer(plain_client)
        assert default_plati._search_rows == 80
        assert default_plati._max_detail_fetches == 12
        assert default_plati._early_exit_target == 5
        assert default_plati._http._semaphore._value == 3
        assert default_plati._http._min_delay_s == 0.25
        assert default_plati._http._timeout_s == 10.0
        assert default_plati._http._max_retries == 2

        default_xbox = XboxCatalogClient(plain_client)
        assert default_xbox._http._semaphore._value == 8
        assert default_xbox._http._min_delay_s == 0.05
        assert default_xbox._http._timeout_s == 8.0
        assert default_xbox._http._max_retries == 1

    # Case 1: Top 5 cheapest candidates are all valid -> exactly 5 /data fetches, breaks immediately
    seller_suffixes = ["Alpha", "Beta", "Gamma", "Delta", "Epsilon", "Zeta", "Eta", "Theta"]
    search_items = [
        {
            "id": 9100 + i,
            "name": f"Starfield Xbox Series X|S Key ({seller_suffixes[i]})",
            "id_seller": 500 + i,
            "price_usd": f"{20.0 + i:.2f}",
            "is_available": 1,
        }
        for i in range(8)
    ]
    fetched_case1: list[int] = []

    def handler_case1(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path.endswith("/api/suggest.ashx"):
            return httpx.Response(200, json=[])
        if path.endswith("/cataloguer/front/products"):
            return httpx.Response(200, json=make_cataloguer_payload(list(reversed(search_items))))
        if path.endswith("/api/products/list2"):
            return httpx.Response(200, json=[])
        if "/api/products/" in path and path.endswith("/data"):
            pid = int(path.split("/")[-2])
            fetched_case1.append(pid)
            idx = pid - 9100
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=pid,
                    name=f"Starfield Xbox Series X|S Key ({seller_suffixes[idx]})",
                    price_usd=f"{20.0 + idx:.2f}",
                    sells=20 - idx,
                    seller_id=500 + idx,
                ),
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler_case1)) as http_client:
        analyzer = PlatiAnalyzer(http_client, min_delay_s=0.0)
        results, stats = await analyzer.find_key_competitors_with_stats(
            "Starfield", edition="Standard"
        )

    assert len(results) == 5
    assert [r.product_id for r in results] == [9100, 9101, 9102, 9103, 9104]
    assert fetched_case1 == [9100, 9101, 9102, 9103, 9104]
    assert stats.detail_fetched == 5
    assert stats.valid_total == 5

    # Case 2: Cheapest candidate has sneaky account-activation description -> rejected,
    # continues to 6th candidate and breaks immediately once 5 valid keys are confirmed.
    fetched_case2: list[int] = []

    def handler_case2(request: httpx.Request) -> httpx.Response:
        path = urlparse(str(request.url)).path
        if path.endswith("/api/suggest.ashx"):
            return httpx.Response(200, json=[])
        if path.endswith("/cataloguer/front/products"):
            return httpx.Response(200, json=make_cataloguer_payload(list(reversed(search_items))))
        if path.endswith("/api/products/list2"):
            return httpx.Response(200, json=[])
        if "/api/products/" in path and path.endswith("/data"):
            pid = int(path.split("/")[-2])
            fetched_case2.append(pid)
            idx = pid - 9100
            info = (
                "Покупка на ваш аккаунт Xbox с заходом!"
                if pid == 9100
                else "<attention>Official 25-digit Xbox digital key.</attention>"
            )
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=pid,
                    name=f"Starfield Xbox Series X|S Key ({seller_suffixes[idx]})",
                    price_usd=f"{20.0 + idx:.2f}",
                    sells=20 - idx,
                    seller_id=500 + idx,
                    info=info,
                ),
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler_case2)) as http_client:
        analyzer = PlatiAnalyzer(http_client, min_delay_s=0.0)
        results2, stats2 = await analyzer.find_key_competitors_with_stats(
            "Starfield", edition="Standard"
        )

    assert len(results2) == 5
    assert [r.product_id for r in results2] == [9101, 9102, 9103, 9104, 9105]
    assert fetched_case2 == [9100, 9101, 9102, 9103, 9104, 9105]
    assert stats2.detail_fetched == 6
    assert stats2.detail_rejected == 1
    assert stats2.valid_total == 5


@pytest.mark.asyncio
async def test_six_hour_xbox_catalog_db_cache_reuse_expiry_and_scan_refresh(
    db, monkeypatch
):
    """
    Verify:
      1. Default `max_games_per_cycle=3` and `recheck_cooldown_hours=4` slice cached sale games to 3 per cycle.
      2. When `XboxGame` has fresh active sale rows (`last_checked_at >= now - 6h`),
         `run_scan_cycle` skips `xbox_catalog.fetch_deals_and_top_games()` and loads
         sale candidates directly from DB.
      3. Once 6 hours elapse (or `force_refresh_catalog=True` via `/scan refresh`),
         `xbox_catalog.fetch_deals_and_top_games()` is invoked again.
      4. Plain `/scan` emits the updated Arabic status message and uses cached mode,
         while `/scan refresh` passes `force_refresh_catalog=True`.
    """
    from unittest.mock import AsyncMock, MagicMock
    from sqlalchemy import update
    from src.modules.market_scanner.scanner_service import (
        DEFAULT_MAX_GAMES_PER_CYCLE,
        DEFAULT_RECHECK_COOLDOWN_HOURS,
        ScanResult,
    )
    from src.modules.telegram_bot.bot import create_bot_and_dispatcher
    from tests.test_telegram_deals_scheduler import (
        ADMIN_ID,
        RecordingBot,
        make_message_update,
    )

    assert DEFAULT_MAX_GAMES_PER_CYCLE == 3
    assert DEFAULT_RECHECK_COOLDOWN_HOURS == 4

    now = datetime.now(tz=timezone.utc) - timedelta(hours=5)

    # Seed 8 active sale games in DB: 1 checked 1h ago (cache anchor, on 4h cooldown),
    # 7 unchecked (`last_checked_at=None`) with discounts 80%..20%.
    async with db() as session:
        session.add(
            XboxGame(
                product_id="9NCACHEANCH1",
                title="Anchor Checked Sale",
                edition="Standard",
                us_list_price_usd=100.00,
                us_sale_price_usd=50.00,
                is_on_sale=True,
                last_checked_at=now - timedelta(hours=1),
            )
        )
        unchecked_pids: list[str] = []
        for i in range(7):
            disc = 80 - i * 10
            pid = f"9NCACHED000{i}"
            unchecked_pids.append(pid)
            session.add(
                XboxGame(
                    product_id=pid,
                    title=f"Cached Sale Game {disc}",
                    edition="Standard",
                    us_list_price_usd=100.00,
                    us_sale_price_usd=float(100 - disc),
                    is_on_sale=True,
                )
            )
        await session.flush()
        await session.execute(
            update(XboxGame)
            .where(XboxGame.product_id.in_(unchecked_pids))
            .values(last_checked_at=None)
        )
        await session.commit()

    catalog_fetches = 0
    plati_checked: list[str] = []

    class CountingCatalog(XboxCatalogClient):
        async def fetch_deals_and_top_games(  # type: ignore[override]
            self, deals_only: bool = False, max_items: int = 60
        ):
            nonlocal catalog_fetches
            catalog_fetches += 1
            return [
                parse_displaycatalog_product(
                    make_dc_product(
                        product_id="9NLIVEREFR01",
                        title="Live Refreshed Deal",
                        list_price=15.00,
                        msrp=60.00,
                        end_date=(now + timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    )
                )
            ]  # type: ignore[list-item]

    class RecordingPlati(PlatiAnalyzer):
        async def find_key_competitors(self, title: str, **_: Any):  # type: ignore[override]
            plati_checked.append(title)
            return []

    async with httpx.AsyncClient() as http_client:
        service = ScannerService(
            xbox_catalog=CountingCatalog(http_client, min_delay_s=0.0),
            plati_analyzer=RecordingPlati(http_client, min_delay_s=0.0),
        )

        # 1. Cache HIT: 0 Xbox Store HTTP calls; slices top 3 unchecked sale games by default
        async with db() as session:
            res_cached = await service.run_scan_cycle(session, now=now)
            await session.commit()

        assert catalog_fetches == 0
        assert res_cached.games_scanned == 8
        assert res_cached.games_upserted == 0
        assert res_cached.games_evaluated == 3
        assert plati_checked == [
            "Cached Sale Game 80",
            "Cached Sale Game 70",
            "Cached Sale Game 60",
        ]

        # 2. Next run 30m later: still hits DB cache and picks the next 3 games (50%, 40%, 30%)
        plati_checked.clear()
        async with db() as session:
            await service.run_scan_cycle(session, now=now + timedelta(minutes=30))
            await session.commit()

        assert catalog_fetches == 0
        assert plati_checked == [
            "Cached Sale Game 50",
            "Cached Sale Game 40",
            "Cached Sale Game 30",
        ]

        # 3. Next run 40m later: picks the remaining 7th game (20% off)
        plati_checked.clear()
        async with db() as session:
            await service.run_scan_cycle(session, now=now + timedelta(minutes=40))
            await session.commit()

        assert catalog_fetches == 0
        assert plati_checked == ["Cached Sale Game 20"]

        # 4. force_refresh_catalog=True forces live Xbox Store fetch even while cache is fresh
        plati_checked.clear()
        async with db() as session:
            res_forced = await service.run_scan_cycle(
                session,
                now=now + timedelta(minutes=45),
                force_refresh_catalog=True,
            )
            await session.commit()

        assert catalog_fetches == 1
        assert res_forced.games_upserted == 1
        assert plati_checked == ["Live Refreshed Deal"]

        # 5. After 6 hours expire (`now + 7h`), cache is stale and auto-refreshes from Xbox Store
        plati_checked.clear()
        async with db() as session:
            await service.run_scan_cycle(session, now=now + timedelta(hours=7))
            await session.commit()

        assert catalog_fetches == 2
        assert plati_checked == ["Live Refreshed Deal"]

    # 6. Telegram /scan vs /scan refresh integration
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(
        return_value=ScanResult(games_scanned=3, games_upserted=0, games_evaluated=3, elapsed_seconds=4.25)
    )
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db,
        scanner_service=mock_scanner,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_message_update("/scan", update_id=101))  # type: ignore[arg-type]
    assert bot.sent_payloads[0][1] == "🔍 جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)..."
    assert "Elapsed: 4.25s" in bot.sent_payloads[-1][1]
    assert mock_scanner.run_scan_cycle.await_count == 1
    assert mock_scanner.run_scan_cycle.await_args.kwargs.get("force_refresh_catalog") in (None, False)

    mock_scanner.run_scan_cycle.reset_mock()
    await dp.feed_update(bot, make_message_update("/scan refresh", update_id=102))  # type: ignore[arg-type]
    assert mock_scanner.run_scan_cycle.await_count == 1
    assert mock_scanner.run_scan_cycle.await_args.kwargs.get("force_refresh_catalog") is True


@pytest.mark.asyncio
async def test_xbox_catalog_deals_only_bounds_pages_items_timeout_and_retries():
    """
    Verify ``XboxCatalogClient.fetch_deals_and_top_games(deals_only=True, max_items=60)``:
      1. Fetches only the ``Deal`` list (never ``TopPaid``).
      2. Stops pagination at max 2 pages even when page 2 returns another ``encodedCT``.
      3. Enforces ``max_items`` cap, 8s HTTP timeout, and ``max_retries <= 1``.
    """
    browse_urls: list[str] = []
    emerald_calls = 0
    seen_timeouts: list[Any] = []
    dc_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal emerald_calls, dc_calls
        url_str = str(request.url)
        seen_timeouts.append(request.extensions.get("timeout"))
        if "xbox.com/en-US/games/browse" in url_str:
            browse_urls.append(url_str)
            assert "Price=OnSale" in url_str
            return httpx.Response(
                200,
                json={
                    "channels": {
                        "DEALS_CHAN": {
                            "data": {
                                "products": [{"productId": f"9NDEAL0000{i:02d}"} for i in range(4)],
                                "encodedCT": "PAGE_2_TOKEN",
                            }
                        }
                    }
                },
            )
        if "emerald.xboxservices.com/xboxcomfd/browse" in url_str:
            emerald_calls += 1
            return httpx.Response(
                200,
                json={
                    "channels": {
                        "DEALS_CHAN": {
                            "products": [{"productId": f"9NDEAL0000{i:02d}"} for i in range(4, 10)],
                            # Page 2 still has a token, but max_pages=2 must stop before page 3!
                            "encodedCT": "PAGE_3_SHOULD_NOT_FETCH",
                        }
                    }
                },
            )
        if "displaycatalog.mp.microsoft.com" in url_str:
            dc_calls += 1
            if dc_calls == 1:
                # 1st attempt fails transiently -> 1 retry succeeds; max_retries=1 allows 1 retry
                return httpx.Response(503)
            qs = parse_qs(urlparse(url_str).query)
            pids = qs["bigIds"][0].split(",")
            return httpx.Response(
                200,
                json={
                    "Products": [
                        make_dc_product(
                            product_id=pid,
                            title=f"Deal Game {pid[-2:]}",
                            list_price=14.99,
                            msrp=49.99,
                        )
                        for pid in pids
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        catalog = XboxCatalogClient(
            client, min_delay_s=0.0, base_backoff_s=0.0, max_retries=3, timeout_s=25.0
        )
        games = await catalog.fetch_deals_and_top_games(deals_only=True, max_items=6)

    assert len(browse_urls) == 1
    assert emerald_calls == 1  # Page 1 browse + Page 2 emerald only (max 2 pages)
    assert dc_calls == 2  # 1 initial failure + 1 retry
    assert len(games) == 6
    assert [g.product_id for g in games] == [f"9NDEAL0000{i:02d}" for i in range(6)]
    for t in seen_timeouts:
        if isinstance(t, dict):
            assert t.get("read") == 8.0


@pytest.mark.asyncio
async def test_immediate_catalog_commit_per_game_commit_and_timeout_step_telemetry(
    tmp_path, monkeypatch
):
    """
    Verify:
      1. Xbox catalog rows + XBOX_CATALOG_REFRESHED_AT are committed to DB IMMEDIATELY
         before any Plati competitor lookup begins.
      2. Each evaluated game commits its ``last_checked_at`` + ``MarketOpportunity`` to DB
         immediately after finishing (never buffered until the end of the 3-game loop).
      3. On timeout during game #2, ``ScanTimeoutError`` & ``cmd_scan`` report the exact
         step (``checking_plati:Deal 70``) and elapsed seconds, while catalog rows and game #1's
         progress remain durably committed in DB for the next cycle's 6h cache hit.
    """
    import asyncio
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from src.core.schemas import CompetitorListing
    from src.modules.market_scanner.scanner_service import (
        CATALOG_REFRESHED_AT_KEY,
        ScanProgress,
        ScanTimeoutError,
    )
    from src.modules.telegram_bot import handlers as handlers_mod

    db_file = tmp_path / "per_game_commit.db"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory():
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    now = datetime.now(tz=timezone.utc) - timedelta(hours=5)

    async with session_factory() as session:
        session.add(
            MSAccount(
                email="pergame@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=200.0,
                funding_rate=0.85,
                status="active",
            )
        )

    future_end = (now + timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    dc_products = [
        make_dc_product(product_id="9NPGAME80000", title="Deal 80", list_price=10.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NPGAME70000", title="Deal 70", list_price=15.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NPGAME60000", title="Deal 60", list_price=20.00, msrp=50.00, end_date=future_end),
        make_dc_product(product_id="9NPGAME50000", title="Deal 50", list_price=25.00, msrp=50.00, end_date=future_end),
    ]
    xbox_http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal xbox_http_calls
        url_str = str(request.url)
        if "xbox.com/en-US/games/browse" in url_str:
            xbox_http_calls += 1
            return httpx.Response(
                200,
                json={"Items": [{"Id": p["ProductId"]} for p in dc_products]},
            )
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(200, json={"Products": dc_products})
        raise AssertionError(f"Unexpected URL: {url_str}")

    observations: dict[str, Any] = {}
    hang_on_deal_70 = True

    class InspectingPlatiAnalyzer(PlatiAnalyzer):
        async def find_key_competitors(self, title: str, **_: Any):  # type: ignore[override]
            async with session_factory() as probe:
                games_in_db = (await probe.scalars(select(XboxGame))).all()
                stamp = await probe.get(SystemSetting, CATALOG_REFRESHED_AT_KEY)
                if title == "Deal 80":
                    # Catalog MUST already be committed before 1st Plati check!
                    observations["catalog_count_before_plati_1"] = len(games_in_db)
                    observations["catalog_stamp_before_plati_1"] = stamp.value if stamp else None
                elif title == "Deal 70":
                    # Game #1 (Deal 80) MUST already have last_checked_at & opportunity committed before Game #2 starts!
                    g80 = await probe.get(XboxGame, "9NPGAME80000")
                    opp80 = await probe.scalar(
                        select(MarketOpportunity).where(
                            MarketOpportunity.xbox_product_id == "9NPGAME80000"
                        )
                    )
                    observations["deal80_checked_before_plati_2"] = g80.last_checked_at if g80 else None
                    observations["deal80_opp_before_plati_2"] = opp80 is not None
                    if hang_on_deal_70:
                        await asyncio.sleep(5.0)
            return [
                CompetitorListing(
                    product_id=81001,
                    title=f"{title} Xbox Series X|S Key",
                    price_usd=Decimal("30.00"),
                    sales_count=20,
                    seller_id=55555,
                    seller_name="RivalSeller",
                )
            ]

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        svc = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=InspectingPlatiAnalyzer(http_client, min_delay_s=0.0),
            min_competitor_sales=5,
        )

        # Run 1: Times out during Deal 70 -> ScanTimeoutError reports exact step & elapsed seconds
        progress = ScanProgress()
        with pytest.raises(ScanTimeoutError) as exc_info:
            async with session_factory() as session:
                await svc.run_scan_cycle(
                    session,
                    now=now,
                    timeout_seconds=0.15,
                    progress=progress,
                )

        assert exc_info.value.current_step == "checking_plati:Deal 70"
        assert "checking_plati:Deal 70" in str(exc_info.value)
        assert observations["catalog_count_before_plati_1"] == 4
        assert observations["catalog_stamp_before_plati_1"] is not None
        assert observations["deal80_checked_before_plati_2"] is not None
        assert observations["deal80_opp_before_plati_2"] is True

        # Verify durable DB state after timeout: all 4 games cached, Deal 80 committed, Deal 70/60/50 still unchecked
        async with session_factory() as session:
            all_games = {
                g.product_id: g for g in (await session.scalars(select(XboxGame))).all()
            }
            assert len(all_games) == 4
            assert all_games["9NPGAME80000"].last_checked_at is not None
            assert all_games["9NPGAME70000"].last_checked_at is None
            assert all_games["9NPGAME60000"].last_checked_at is None
            assert all_games["9NPGAME50000"].last_checked_at is None

        # Run 2 (5 minutes later, no longer hanging): hits 6h DB cache (0 Xbox HTTP calls!) and processes Deal 70, 60, 50
        hang_on_deal_70 = False
        assert xbox_http_calls == 1
        async with session_factory() as session:
            res2 = await svc.run_scan_cycle(session, now=now + timedelta(minutes=5))

        assert xbox_http_calls == 1
        assert res2.games_scanned == 4
        assert res2.games_evaluated == 3
        assert res2.elapsed_seconds >= 0.0
        assert "checking_plati:Deal 70" in res2.step_timings

        # Run 2b (3 hours later): all 4 games are within default recheck_cooldown_hours=4 -> 0 evaluated
        async with session_factory() as session:
            res_cool = await svc.run_scan_cycle(session, now=now + timedelta(hours=3))
        assert res_cool.games_evaluated == 0

        # Run 2c (4.5 hours later): default recheck_cooldown_hours=4 expired -> rechecks top 3
        async with session_factory() as session:
            res_recheck = await svc.run_scan_cycle(
                session, now=now + timedelta(hours=4, minutes=30)
            )
        assert res_recheck.games_evaluated == 3

        # Run 3 via /scan with timeout reports exact step and elapsed seconds in Telegram message
        hang_on_deal_70 = True
        monkeypatch.setattr(handlers_mod, "DEFAULT_SCAN_TIMEOUT_SECONDS", 0.15)
        async with session_factory() as session:
            # Reset Deal 70 last_checked_at so it's picked again
            g70 = await session.get(XboxGame, "9NPGAME70000")
            assert g70 is not None
            g70.last_checked_at = None

        cmd_replies: list[str] = []
        msg = SimpleNamespace(
            chat=SimpleNamespace(id=123),
            bot=None,
            answer=AsyncMock(side_effect=lambda text, **_: cmd_replies.append(text)),
        )
        await handlers_mod.cmd_scan(
            msg,  # type: ignore[arg-type]
            session_factory=session_factory,
            scanner_service=svc,
        )
        assert cmd_replies[0] == "🔍 جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)..."
        assert any(
            "checking_plati:Deal 70" in r and "timed out" in r for r in cmd_replies
        )

    await engine.dispose()


@pytest.mark.asyncio
async def test_local_scan_full_accuracy_toppaid_deals_filter_and_sort(
    tmp_path, monkeypatch, capsys
):
    """
    Verify `scripts/local_scan.py` & `ScannerService` unrestricted full-accuracy scan:
      1. CLI defaults match `max_games=100`, `min_list_price=14.99`, `search_rows=500`, `cooldown=0`.
      2. Fetches BOTH `Deal` and `TopPaid` lists from Xbox Store.
      3. Pre-filters `us_list_price_usd >= 14.99` (excludes $12.99 indie game despite 85% off).
      4. Sorts remaining candidates by dollar discount descending ($40 off beats $15 off).
      5. Queries Plati `search.ashx` with `pagesize=500` & `currency=USD` (base title, no 'xbox'), sorts by USD price asc.
      6. Sends Deal Cards directly to `TELEGRAM_ADMIN_ID` without starting polling and prints live progress.
    """
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, MagicMock
    from scripts.local_scan import _parse_args, run_local_scan
    from tests.test_telegram_deals_scheduler import ADMIN_ID, RecordingBot

    args = _parse_args([])
    assert args.max_games == 100
    assert args.min_list_price == Decimal("14.99")
    assert args.search_rows == 80
    assert args.cooldown_hours == 0
    assert args.use_cache is False

    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "DRY_RUN", True)

    db_file = tmp_path / "local_full_scan.db"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory():
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    async with session_factory() as session:
        session.add(
            MSAccount(
                email="localscan@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=500.0,
                funding_rate=0.85,
                status="active",
            )
        )

    # 3 sale games:
    # - Indie Cheap ($12.99 -> $1.99, 85% off, -$11.00): MUST be filtered out (< $14.99)
    # - Mid Deal ($19.99 -> $4.99, 75% off, -$15.00): 2nd by dollar discount
    # - TopPaid AAA ($69.99 -> $29.99, 57% off, -$40.00): 1st by dollar discount!
    dc_products = [
        make_dc_product(
            product_id="9NCHEAPINDIE",
            title="Cheap Indie Game",
            list_price=1.99,
            msrp=12.99,
        ),
        make_dc_product(
            product_id="9NMIDDEAL001",
            title="Mid Price Deal",
            list_price=4.99,
            msrp=19.99,
        ),
        make_dc_product(
            product_id="9NTOPPAIDAAA",
            title="TopPaid AAA Blockbuster",
            list_price=29.99,
            msrp=69.99,
        ),
    ]

    seen_browse: list[str] = []
    plati_query_order: list[str] = []
    search_pagesizes: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        parsed = urlparse(url_str)
        qs = parse_qs(parsed.query)

        if "xbox.com/en-US/games/browse" in url_str:
            if "Price=OnSale" in url_str:
                seen_browse.append("Deal")
                return httpx.Response(
                    200,
                    json={
                        "Items": [
                            {"Id": "9NCHEAPINDIE"},
                            {"Id": "9NMIDDEAL001"},
                        ]
                    },
                )
            seen_browse.append("TopPaid")
            return httpx.Response(
                200,
                json={"Items": [{"Id": "9NTOPPAIDAAA"}]},
            )
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(200, json={"Products": dc_products})
        if parsed.path.endswith("/api/suggest.ashx"):
            return httpx.Response(200, json=[])
        if parsed.path.endswith("/cataloguer/front/products"):
            q = qs.get("productName", [""])[0]
            plati_query_order.append(q)
            search_pagesizes.append(int(qs.get("count", ["0"])[0]))
            if "TopPaid AAA Blockbuster" in q:
                return httpx.Response(
                    200,
                    json=make_cataloguer_payload(
                        [
                            {
                                "id": 5002,
                                "name": "TopPaid AAA Blockbuster Xbox Series X|S Key",
                                "id_seller": 77,
                                "price_usd": "42.00",
                                "is_available": 1,
                            },
                            {
                                "id": 5001,
                                "name": "TopPaid AAA Blockbuster Xbox Series X|S Key",
                                "id_seller": 78,
                                "price_usd": "35.00",
                                "is_available": 1,
                            },
                        ]
                    ),
                )
            if "Mid Price Deal" in q:
                return httpx.Response(
                    200,
                    json=make_cataloguer_payload(
                        [
                            {
                                "id": 5003,
                                "name": "Mid Price Deal Xbox Series X|S Key",
                                "id_seller": 79,
                                "price_usd": "10.00",
                                "is_available": 1,
                            }
                        ]
                    ),
                )
            raise AssertionError(f"Filtered <$14.99 game should not be searched on Plati: {q}")
        if parsed.path.endswith("/api/products/list2"):
            return httpx.Response(200, json=[])

        if "/api/products/5001/data" in parsed.path:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=5001,
                    name="TopPaid AAA Blockbuster Xbox Series X|S Key",
                    price_usd="35.00",
                    sells=20,
                    seller_id=78,
                ),
            )
        if "/api/products/5002/data" in parsed.path:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=5002,
                    name="TopPaid AAA Blockbuster Xbox Series X|S Key",
                    price_usd="42.00",
                    sells=10,
                    seller_id=77,
                ),
            )
        if "/api/products/5003/data" in parsed.path:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=5003,
                    name="Mid Price Deal Xbox Series X|S Key",
                    price_usd="10.00",
                    sells=15,
                    seller_id=79,
                ),
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    bot = RecordingBot()
    digi_client = MagicMock()
    digi_client.set_product_active = AsyncMock(return_value=None)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        result = await run_local_scan(
            session_factory=session_factory,
            bot=bot,
            digiseller_client=digi_client,
            http_client=http_client,
            admin_id=ADMIN_ID,
            skip_init_db=True,
        )

    assert set(seen_browse) == {"Deal", "TopPaid"}
    assert plati_query_order == ["TopPaid AAA Blockbuster", "Mid Price Deal"]
    assert all(ps == 80 for ps in search_pagesizes)
    assert result.games_scanned == 3
    assert result.games_evaluated == 2
    assert len(result.opportunities) == 2

    # Deal cards sent directly to TELEGRAM_ADMIN_ID via Bot without polling
    assert len(bot.sent_payloads) == 2
    assert all(chat_id == ADMIN_ID for chat_id, _, _ in bot.sent_payloads)
    assert "TopPaid AAA Blockbuster" in bot.sent_payloads[0][1]
    assert "$35.00" in bot.sent_payloads[0][1]

    captured_stdout = capsys.readouterr().out
    assert "TopPaid+Deals" in captured_stdout
    assert "TopPaid AAA Blockbuster" in captured_stdout
    assert "Scan Complete" in captured_stdout

    await engine.dispose()


def test_punctuation_normalization_and_edition_keywords_without_edition_word():
    """
    Verify:
      1. Punctuation (`:`, `-`, `|`, `/`, `_`) normalizes into spaces so `"2:Ultimate"`
         tokenizes cleanly into `["2", "ultimate"]`.
      2. Primary edition keywords (`ultimate`, `deluxe`, `gold`, `complete`, `definitive`,
         `goty`) match without requiring the literal word `"edition"`.
      3. Standard edition strictly rejects `ultimate`, `deluxe`, `gold`, `complete`,
         `bundle`, and `dlc` listings.
      4. Ultimate edition matches any Xbox key listing containing `ultimate` for that base game.
    """
    from src.modules.market_scanner._editions import (
        editions_match,
        extract_edition,
        normalize_title_punctuation,
    )

    for sep in (":", "-", "|", "/", "_"):
        norm = normalize_title_punctuation(f"Red Dead Redemption 2{sep}Ultimate")
        assert norm.lower().split() == ["red", "dead", "redemption", "2", "ultimate"]
        assert extract_edition(f"Red Dead Redemption 2{sep}Ultimate Xbox Key") == "Ultimate"

    for listing_title, expected_edition in [
        ("RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY", "Ultimate"),
        ("Alan Wake 2 Deluxe Xbox Key", "Deluxe"),
        ("Far Cry 6 Gold Xbox Key", "Gold"),
        ("The Witcher 3 Complete Xbox Key", "Complete"),
        ("Mafia Definitive Xbox Key", "Definitive"),
        ("Fallout 4 GOTY Xbox Key", "GOTY"),
        ("Skyrim Anniversary Xbox Key", "Anniversary"),
    ]:
        assert extract_edition(listing_title) == expected_edition
        assert editions_match(expected_edition, listing_title) is True

    # Standard edition strictly rejects all non-standard editions + bundle + dlc
    for rejected in [
        "Red Dead Redemption 2 Ultimate Xbox Key",
        "Red Dead Redemption 2 Deluxe Xbox Key",
        "Red Dead Redemption 2 Gold Xbox Key",
        "Red Dead Redemption 2 Complete Xbox Key",
        "Red Dead Redemption 2 Anniversary Xbox Key",
        "Red Dead Redemption 2 GOTY Xbox Key",
        "Red Dead Redemption 2 Bundle Xbox Key",
        "Red Dead Redemption 2 DLC Xbox Key",
    ]:
        assert editions_match("Standard", rejected) is False
        ok, _ = is_valid_xbox_key_listing(
            xbox_title="Red Dead Redemption 2",
            xbox_edition="Standard",
            listing_title=rejected,
            listing_description="25-digit official Xbox key",
        )
        assert ok is False, f"Standard should reject {rejected!r}"

    # Ultimate matches Xbox key listings with colon-joined or word-only Ultimate
    for valid_ult in [
        "Red Dead Redemption 2:Ultimate Edition XBOX ONE X|S KEY",
        "RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY",
        "Red Dead Redemption 2 Ultimate Bundle Xbox Key",
    ]:
        ok, reason = is_valid_xbox_key_listing(
            xbox_title="Red Dead Redemption 2: Ultimate Edition",
            xbox_edition="Ultimate",
            listing_title=valid_ult,
            listing_description="25-digit official Xbox key",
        )
        assert ok is True, f"Ultimate should accept {valid_ult!r}, got {reason}"


@pytest.mark.asyncio
async def test_plati_analyzer_rdr2_ultimate_xbox_query_price_order_and_10_detail_limit():
    """
    Verify PlatiAnalyzer finds actual lowest-price Xbox Ultimate keys ($15.98 & $16.15)
    instead of higher-priced ($21.27) listings:
      - Strips colons/edition noise and does NOT append `"xbox"` -> `"Red Dead Redemption 2"`
      - Passes `"order": "price"`, `"pagesize": 500`, and `"currency": "USD"` to `search.ashx`
      - Pre-sorts ALL matching candidates by USD price ascending and hydrates top 10 cheapest
        (surviving 7 sneaky rejections before hitting the 3 valid keys).
    """
    captured_search_params: list[dict[str, str]] = []
    fetched_detail_ids: list[int] = []

    # Include non-Xbox platforms, Standard edition, 7 sneaky account-activation Ultimate Xbox
    # listings ($11.00-$12.50) to verify up to 10 detail fetches are allowed, then the two
    # genuine cheap Xbox keys ($15.98 and $16.15) plus $21.27.
    sneaky_listings = [
        {
            "id": 7000 + i,
            "name": "Red Dead Redemption 2: Ultimate Edition Xbox Series X|S Key",
            "id_seller": 800 + i,
            "price_usd": f"{11.00 + i * 0.25:.2f}",
            "is_available": 1,
        }
        for i in range(7)
    ]

    search_products = [
        # Higher-priced listing appearing first in raw payload
        {
            "id": 7200,
            "name": "Red Dead Redemption 2 Ultimate Edition Xbox Series X|S Key (Global)",
            "id_seller": 910,
            "price_usd": "21.27",
            "is_available": 1,
        },
        # Non-Xbox platforms & Standard edition that must be filtered before /data
        {
            "id": 7301,
            "name": "Red Dead Redemption 2: Ultimate Edition Steam Key",
            "id_seller": 911,
            "price_usd": "9.50",
            "is_available": 1,
        },
        {
            "id": 7302,
            "name": "Red Dead Redemption 2: Ultimate Edition Rockstar Social Club Key",
            "id_seller": 912,
            "price_usd": "10.00",
            "is_available": 1,
        },
        {
            "id": 7303,
            "name": "Red Dead Redemption 2: Ultimate Edition PSN Key",
            "id_seller": 913,
            "price_usd": "10.50",
            "is_available": 1,
        },
        {
            "id": 7304,
            "name": "Red Dead Redemption 2 Xbox One X|S Key",
            "id_seller": 914,
            "price_usd": "10.99",
            "is_available": 1,
        },
        # Actual cheapest valid Ultimate Xbox keys placed out-of-order in raw payload
        {
            "id": 7102,
            "name": "RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY",
            "id_seller": 902,
            "price_usd": "16.15",
            "is_available": 1,
        },
        {
            "id": 7101,
            "name": "Red Dead Redemption 2:Ultimate Edition XBOX ONE X|S KEY",
            "id_seller": 901,
            "price_usd": "15.98",
            "is_available": 1,
        },
        *sneaky_listings,
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            captured_search_params.append(dict(request.url.params))
            return httpx.Response(200, json=make_cataloguer_payload(search_products))
        if "/api/products/list2" in url_str:
            return httpx.Response(200, json=[])
        if "/api/products/" in url_str and "/data" in url_str:
            pid = int(url_str.split("/api/products/")[1].split("/data")[0])
            fetched_detail_ids.append(pid)
            if 7000 <= pid < 7007:
                idx = pid - 7000
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=pid,
                        name="Red Dead Redemption 2: Ultimate Edition Xbox Series X|S Key",
                        price_usd=f"{11.00 + idx * 0.25:.2f}",
                        sells=50,
                        seller_id=800 + idx,
                        info="Покупка на ваш аккаунт Xbox с заходом!",
                    ),
                )
            if pid == 7101:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=7101,
                        name="Red Dead Redemption 2:Ultimate Edition XBOX ONE X|S KEY",
                        price_usd="15.98",
                        sells=42,
                        seller_id=901,
                        seller_name="NeMeNi",
                        info=(
                            "25-digit Xbox US/Global digital key code. "
                            "Подарок за отзыв! Смена региона аккаунта и VPN активация. "
                            "Без входа в ваш аккаунт."
                        ),
                    ),
                )
            if pid == 7102:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=7102,
                        name="RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY",
                        price_usd="16.15",
                        sells=31,
                        seller_id=902,
                        info="25-digit official Xbox key, no account login",
                    ),
                )
            if pid == 7200:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=7200,
                        name="Red Dead Redemption 2 Ultimate Edition Xbox Series X|S Key (Global)",
                        price_usd="21.27",
                        sells=19,
                        seller_id=910,
                        info="25-digit Xbox digital key",
                    ),
                )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        analyzer = PlatiAnalyzer(http_client, min_delay_s=0.0)
        results, stats = await analyzer.find_key_competitors_with_stats(
            "Red Dead Redemption 2: Ultimate Edition",
            edition="Ultimate",
        )

    assert len(captured_search_params) == 1
    params = captured_search_params[0]
    assert params["productName"] == "Red Dead Redemption 2"
    assert params["sortBy"] == "price-asc"
    assert params["attributes[]"] == "37799-80935"
    assert params["currency"] == "USD"

    # 7 sneaky ($11..$12.50) + 3 genuine ($15.98, $16.15, $21.27) = 10 detail fetches
    assert len(fetched_detail_ids) == 10
    assert stats.detail_fetched == 10
    assert [r.product_id for r in results] == [7101, 7102, 7200]
    assert [r.price_usd for r in results] == [
        Decimal("15.98"),
        Decimal("16.15"),
        Decimal("21.27"),
    ]
    assert results[0].seller_name == "NeMeNi"
    assert results[0].title == "Red Dead Redemption 2:Ultimate Edition XBOX ONE X|S KEY"
    assert results[1].title == "RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY"


@pytest.mark.asyncio
async def test_format_deal_card_displays_top_3_competitor_ladder_and_scanner_integration(db):
    """
    Verify:
      1. format_deal_card displays the top-3 valid Plati Xbox key competitors as:
         `#1: $16.90 (Gamesfor_Xbox, 44 sales) | #2: $19.30 | #3: $20.38`
      2. ScannerService.run_scan_cycle captures the true #1 cheapest VPN/Argentina key
         ($16.90) ahead of $19.30 and $20.38 while rejecting $8.99 Xbox Accounts and
         $5.90 Cosmetic Packs, and wires the top-3 competitors into ScanResult & Deal Card.
    """
    from src.core.schemas import CompetitorListing
    from src.modules.telegram_bot.deal_cards import format_deal_card

    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    sale_end = (now + timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
            return httpx.Response(200, json={"Items": [{"Id": "9NSPACEMAR2"}]})
        if "xbox.com/en-US/games/browse" in url_str:
            return httpx.Response(200, json={"Items": []})
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(
                200,
                json={
                    "Products": [
                        make_dc_product(
                            product_id="9NSPACEMAR2",
                            title="Warhammer 40,000: Space Marine 2",
                            list_price=10.00,
                            msrp=69.99,
                            end_date=sale_end,
                        )
                    ]
                },
            )
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(
                200,
                json=make_cataloguer_payload(
                    [
                        {
                            "id": 9804,
                            "name": "Warhammer 40,000: Space Marine 2 Xbox Account",
                            "price_usd": "8.99",
                            "id_seller": 14,
                            "is_available": 1,
                        },
                        {
                            "id": 9805,
                            "name": "Warhammer 40,000: Space Marine 2 Cosmetic Pack Xbox",
                            "price_usd": "5.90",
                            "id_seller": 15,
                            "is_available": 1,
                        },
                        {
                            "id": 9801,
                            "name": "Warhammer 40,000: Space Marine 2 Xbox Series X|S Key Argentina VPN",
                            "price_usd": "16.90",
                            "id_seller": 11,
                            "is_available": 1,
                        },
                        {
                            "id": 9802,
                            "name": "Warhammer 40000 Space Marine 2 Xbox Key US",
                            "price_usd": "19.30",
                            "id_seller": 12,
                            "is_available": 1,
                        },
                        {
                            "id": 9803,
                            "name": "Warhammer 40,000: Space Marine 2 Xbox Key Global",
                            "price_usd": "20.38",
                            "id_seller": 13,
                            "is_available": 1,
                        },
                    ]
                ),
            )
        if "/api/products/list2" in url_str:
            return httpx.Response(200, json=[])
        if "/api/products/9801/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=9801,
                    name="Warhammer 40,000: Space Marine 2 Xbox Series X|S Key Argentina VPN",
                    price_usd="16.90",
                    sells=44,
                    seller_id=11,
                    seller_name="Gamesfor_Xbox",
                    info="Official 25-digit Xbox key. Activation via Argentina VPN.",
                ),
            )
        if "/api/products/9802/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=9802,
                    name="Warhammer 40000 Space Marine 2 Xbox Key US",
                    price_usd="19.30",
                    sells=20,
                    seller_id=12,
                    seller_name="USKeys",
                    info="25-digit official Xbox key.",
                ),
            )
        if "/api/products/9803/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=9803,
                    name="Warhammer 40,000: Space Marine 2 Xbox Key Global",
                    price_usd="20.38",
                    sells=12,
                    seller_id=13,
                    seller_name="GlobalKeys",
                    info="25-digit digital key.",
                ),
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        service = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
        )
        async with db() as session:
            result = await service.run_scan_cycle(session, now=now)
            db_game = await session.get(XboxGame, "9NSPACEMAR2")

    assert len(result.opportunities) == 1
    opp = result.opportunities[0]
    assert opp.lowest_plati_key_price_usd == 16.90
    assert opp.competitor_product_id == "9801"
    assert db_game is not None

    top3 = result.top_competitors_by_pid.get("9NSPACEMAR2")
    assert top3 is not None and len(top3) == 3
    assert [c.price_usd for c in top3] == [
        Decimal("16.90"),
        Decimal("19.30"),
        Decimal("20.38"),
    ]

    expected_ladder = "#1: $16.90 (Gamesfor_Xbox, 44 sales) | #2: $19.30 | #3: $20.38"
    # Works both with explicit top_competitors argument AND via opportunity from ScanResult
    card_explicit = format_deal_card(opp, db_game, now=now, top_competitors=top3)
    card_implicit = format_deal_card(opp, db_game, now=now)
    assert expected_ladder in card_explicit
    assert expected_ladder in card_implicit

    # Also verify explicit CompetitorListing list with only 2 competitors
    card_two = format_deal_card(
        opp,
        db_game,
        now=now,
        top_competitors=[
            CompetitorListing(
                product_id=7101,
                title="RDR2 Ultimate",
                price_usd=Decimal("15.98"),
                sales_count=42,
                seller_name="NeMeNi",
            ),
            CompetitorListing(
                product_id=7102,
                title="RDR2 Ultimate",
                price_usd=Decimal("16.15"),
                sales_count=31,
                seller_name="OtherSeller",
            ),
        ],
    )
    assert "#1: $15.98 (NeMeNi, 42 sales) | #2: $16.15" in card_two
    assert "#3:" not in card_two


@pytest.mark.asyncio
async def test_plati_analyzer_witcher3_remastered_base_query_500_and_igor_derish():
    """
    Verify `"The Witcher 3: Wild Hunt — Remastered"` queries Plati with base title
    `"The Witcher 3 Wild Hunt"` (`pagesize=500`, `currency=USD`, NO `"xbox"` appended),
    pre-filters wrong platforms / missing `"xbox"` / Complete / Bundle / accounts in Python,
    sorts ALL matches by USD price ASC, and finds `$19.99 IgorDeRish` as #1.
    """
    captured_params: list[dict[str, str]] = []
    fetched_detail_ids: list[int] = []

    search_products = [
        # Pre-filtered out before /data:
        {"id": 8101, "name": "The Witcher 3: Wild Hunt Steam Key", "price_usd": "5.00", "is_available": 1},
        {"id": 8102, "name": "The Witcher 3: Wild Hunt GOG Key", "price_usd": "6.00", "is_available": 1},
        {"id": 8103, "name": "The Witcher 3: Wild Hunt Series X|S Key", "price_usd": "9.00", "is_available": 1},  # missing 'xbox'
        {"id": 8104, "name": "The Witcher 3: Wild Hunt Xbox Offline Rent P1", "price_usd": "7.00", "is_available": 1},
        {"id": 8105, "name": "The Witcher 3: Wild Hunt Complete Edition Xbox Key", "price_usd": "14.99", "is_available": 1},
        {"id": 8106, "name": "The Witcher 3: Wild Hunt Bundle Xbox Key", "price_usd": "16.00", "is_available": 1},
        {"id": 8107, "name": "The Witcher 3: Wild Hunt Expansion Pass DLC Xbox Key", "price_usd": "8.00", "is_available": 1},
        # Expensive valid listing appearing BEFORE cheapest in raw search results:
        {"id": 8204, "name": "The Witcher 3: Wild Hunt Xbox Series X|S Key", "price_usd": "29.99", "is_available": 1},
        {"id": 8203, "name": "The Witcher 3: Wild Hunt Xbox Key Global", "price_usd": "24.99", "is_available": 1},
        {"id": 8202, "name": "The Witcher 3: Wild Hunt Xbox One Key US", "price_usd": "22.50", "is_available": 1},
        # True #1 cheapest valid Xbox key at $19.99 (no literal 'Remastered' in Plati title):
        {"id": 8201, "name": "The Witcher 3: Wild Hunt XBOX ONE / SERIES X|S KEY", "price_usd": "19.99", "is_available": 1},
    ]

    detail_map = {
        8201: make_digiseller_detail(
            product_id=8201,
            name="The Witcher 3: Wild Hunt XBOX ONE / SERIES X|S KEY",
            price_usd="19.99",
            sells=65,
            seller_id=44401,
            seller_name="IgorDeRish",
            info=(
                "25-значный цифровой ключ Xbox. Активация через VPN Аргентина. "
                "Смените регион аккаунта на redeem.microsoft.com. Подарок за отзыв! "
                "Без входа в ваш аккаунт."
            ),
        ),
        8202: make_digiseller_detail(
            product_id=8202,
            name="The Witcher 3: Wild Hunt Xbox One Key US",
            price_usd="22.50",
            sells=30,
            seller_id=44402,
            seller_name="SellerTwo",
            info="Official 25-digit Xbox key.",
        ),
        8203: make_digiseller_detail(
            product_id=8203,
            name="The Witcher 3: Wild Hunt Xbox Key Global",
            price_usd="24.99",
            sells=18,
            seller_id=44403,
            seller_name="SellerThree",
            info="25-digit Xbox digital key.",
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            captured_params.append(dict(request.url.params))
            return httpx.Response(200, json=make_cataloguer_payload(search_products))
        if "/api/products/list2" in url_str:
            return httpx.Response(200, json=[])
        if "/api/products/" in url_str and "/data" in url_str:
            pid = int(url_str.split("/api/products/")[1].split("/data")[0])
            fetched_detail_ids.append(pid)
            assert pid in detail_map or pid == 8204, f"Unexpected detail fetch for pid={pid}"
            if pid == 8204:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=8204,
                        name="The Witcher 3: Wild Hunt Xbox Series X|S Key",
                        price_usd="29.99",
                        sells=10,
                    ),
                )
            return httpx.Response(200, json=detail_map[pid])
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        analyzer = PlatiAnalyzer(http_client, min_delay_s=0.0)
        results = await analyzer.find_key_competitors(
            "The Witcher 3: Wild Hunt — Remastered",
            edition="Standard",
        )

    assert len(captured_params) == 1
    assert captured_params[0]["productName"] == "The Witcher 3 Wild Hunt"
    assert int(captured_params[0]["count"]) >= 50
    assert captured_params[0]["currency"] == "USD"
    assert "xbox" not in captured_params[0]["productName"].lower()

    assert [r.product_id for r in results[:3]] == [8201, 8202, 8203]
    assert results[0].price_usd == Decimal("19.99")
    assert results[0].seller_name == "IgorDeRish"


def test_description_credential_rejection_vs_gift_vpn_region_allowed():
    """
    Only explicit buyer credential/login/account-purchase descriptions are rejected.
    Bonus gifts ('подарок'), VPN activation, and region change instructions are allowed.
    """
    for bad_desc in [
        "Для активации передайте данные от аккаунта Microsoft.",
        "Нужен логин и пароль от Xbox.",
        "После оплаты требуется вход в ваш аккаунт.",
        "Быстрая покупка на ваш аккаунт Xbox.",
        "Please provide your login after checkout.",
    ]:
        ok, _ = is_valid_xbox_key_listing(
            xbox_title="The Witcher 3: Wild Hunt",
            xbox_edition="Standard",
            listing_title="The Witcher 3: Wild Hunt Xbox Key",
            listing_description=bad_desc,
        )
        assert ok is False, f"Must reject credential/login description: {bad_desc!r}"

    for safe_desc in [
        "25-digit Xbox key. Подарок за положительный отзыв!",
        "Цифровой ключ 25 символов. Активация через VPN Аргентина.",
        "Смените регион вашего аккаунта на account.microsoft.com и введите ключ.",
        "Change region on your Microsoft account using VPN, then redeem code.",
        "Без входа в ваш аккаунт, данные от аккаунта не нужны, логин и пароль не требуются!",
    ]:
        ok, reason = is_valid_xbox_key_listing(
            xbox_title="The Witcher 3: Wild Hunt",
            xbox_edition="Standard",
            listing_title="The Witcher 3: Wild Hunt Xbox Key",
            listing_description=safe_desc,
        )
        assert ok is True, f"False rejection on safe key description {safe_desc!r}: {reason}"


@pytest.mark.asyncio
async def test_local_scan_warns_prominently_when_database_url_is_sqlite(
    tmp_path, monkeypatch, capsys
):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, MagicMock
    from scripts.local_scan import run_local_scan
    from src.modules.market_scanner.scanner_service import ScanResult
    from tests.test_telegram_deals_scheduler import ADMIN_ID, RecordingBot

    @asynccontextmanager
    async def noop_session_factory():
        yield MagicMock()

    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(return_value=ScanResult(games_scanned=0))

    # 1. SQLite DATABASE_URL prints prominent sync warning
    monkeypatch.setattr(settings, "DATABASE_URL", f"sqlite+aiosqlite:///{tmp_path / 'local.db'}")
    await run_local_scan(
        session_factory=noop_session_factory,  # type: ignore[arg-type]
        bot=RecordingBot(),
        digiseller_client=MagicMock(),
        scanner_service=mock_scanner,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))),
        admin_id=ADMIN_ID,
        skip_init_db=True,
    )
    sqlite_out = capsys.readouterr().out
    assert "WARNING" in sqlite_out
    assert "SQLite" in sqlite_out
    assert "Supabase" in sqlite_out
    assert "Vercel" in sqlite_out

    # 2. PostgreSQL / Supabase DATABASE_URL suppresses the SQLite warning & masks credentials
    monkeypatch.setattr(
        settings,
        "DATABASE_URL",
        "postgresql+asyncpg://postgres:supersecret@db.example.supabase.co:5432/postgres",
    )
    await run_local_scan(
        session_factory=noop_session_factory,  # type: ignore[arg-type]
        bot=RecordingBot(),
        digiseller_client=MagicMock(),
        scanner_service=mock_scanner,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))),
        admin_id=ADMIN_ID,
        skip_init_db=True,
    )
    pg_out = capsys.readouterr().out
    assert "SQLite" not in pg_out
    assert "supersecret" not in pg_out
    assert "***@db.example.supabase.co:5432" in pg_out



# ============================================================
#  Section 6: Forensic Regressions & Option C Hybrid Tests
# ============================================================


def test_forensic_filters_7_fixes_comprehensive():
    """
    Regression coverage for all 7 forensic bugs documented in RESEARCH_SEARCH_ENGINE.md:
      1. Negated platform `(не steam)` on ossis #4748139 passes.
      2. Synopsis `"shared living world"` (#3426111) & `"Xbox Home Console feature"` pass.
      3. Named expansion (`Blood and Wine`), cosmetic set (`The Wasp Hunter Set`), and
         `PRODUCT TYPE - ADD-ON` in info reject cleanly without blocking base synopses.
      4. `product['options']` credential fields (#5493519) & activation defaults (#6259258)
         reject while benign optional checkboxes (#5646372) pass.
      5. Description edition mismatch (`Remastered` title vs `Complete Edition` header #5697709).
      6. Clean-titled key inside Xbox Code facet (`from_xbox_code_facet=True`, #5646372 FreshKeys).
      7. `_editions.py` `Standart`, `Revolution`, `Galactic`, `Ultra`, `Cross-Gen`, `Digital Version`,
         and trailing `The`/`&` cleanup.
    """
    from src.modules.market_scanner._editions import (
        editions_match,
        extract_edition,
        strip_edition_markers,
    )
    from src.modules.market_scanner.plati_analyzer import _prefilter_search_item

    # 1. Negated platform passes
    ok_ossis, reason_ossis = is_valid_xbox_key_listing(
        xbox_title="The Witcher 3: Wild Hunt — Remastered",
        xbox_edition="Standard",
        listing_title="KEY The Witcher 3 Wild Hunt – Remastered XBOX, Handheld, PC(не steam) code",
        listing_description="Working 25-digit Xbox key code for your account.",
    )
    assert ok_ossis is True, reason_ossis

    # 2. Synopsis "shared living world" + benign Home Console feature pass
    ok_3426111, reason_3426111 = is_valid_xbox_key_listing(
        xbox_title="Red Dead Redemption 2: Ultimate Edition",
        xbox_edition="Ultimate",
        listing_title="RED DEAD REDEMPTION 2 ULTIMATE EDITION XBOX KEY",
        listing_description=(
            "25-digit official license key. Includes access to the shared living world of Red Dead Online. "
            "Xbox Home Console feature is available."
        ),
    )
    assert ok_3426111 is True, reason_3426111

    # 3. Named expansions, cosmetic sets, and ADD-ON description reject cleanly
    for bad_title, bad_desc in [
        ("THE WITCHER 3: WILD HUNT – BLOOD AND WINE XBOX KEY", "PRODUCT TYPE - ADD-ON. 25-digit key."),
        ("THE WITCHER 3: WILD HUNT HEARTS OF STONE XBOX KEY", "25-digit Xbox key."),
        ("ARC Raiders - The Wasp Hunter Set XBOX Key", "25-digit Xbox key."),
        ("The Witcher 3: Wild Hunt Xbox Key", "PRODUCT TYPE: ADD-ON. Requires the base game."),
    ]:
        ok_bad, _ = is_valid_xbox_key_listing(
            xbox_title="The Witcher 3: Wild Hunt" if "WITCHER" in bad_title.upper() else "ARC Raiders",
            xbox_edition="Standard",
            listing_title=bad_title,
            listing_description=bad_desc,
        )
        assert ok_bad is False, f"Must reject DLC/cosmetic/add-on: {bad_title!r}"

    # 4. product["options"] credentials & account-activation defaults rejected; optional checkbox allowed
    parsed_cred = parse_product_data_payload(
        {
            "retval": 0,
            "product": {
                "id": 5493519,
                "name": "ARC Raiders XBOX+PC KEY",
                "is_available": 1,
                "prices": {"default": {"USD": 28.89}},
                "statistics": {"sales": 10},
                "seller": {"id": 901, "name": "Blvckgamer"},
                "info": "PRODUCT TYPE: Purchase Service. Official Xbox key.",
                "options": [
                    {"id": 1, "type": "text", "label": "Email Xbox profile", "comment": "", "required": 1},
                    {"id": 2, "type": "text", "label": "Pass Xbox profile", "comment": "", "required": 1},
                ],
            },
        }
    )
    assert parsed_cred is not None
    ok_cred, rej_cred = is_valid_xbox_key_listing(
        xbox_title="ARC Raiders",
        xbox_edition="Standard",
        listing_title=parsed_cred["title"],
        listing_description=parsed_cred["description"],
        options=parsed_cred["options"],
        options_text=parsed_cred["options_text"],
    )
    assert ok_cred is False
    assert rej_cred in ("rejected_options_credentials", "rejected_description_keyword")

    parsed_acc_opt = parse_product_data_payload(
        {
            "retval": 0,
            "product": {
                "id": 6259258,
                "name": "Warhammer 40,000: Space Marine 2 XBOX Key",
                "is_available": 1,
                "prices": {"default": {"USD": 8.99}},
                "statistics": {"sales": 5},
                "seller": {"id": 902, "name": "DiscountStore"},
                "info": "To any account.",
                "options": [
                    {
                        "id": 10,
                        "type": "radio",
                        "label": "Choose region",
                        "required": 1,
                        "variants": [{"text": "Egypt (New account)", "default": 1}],
                    }
                ],
            },
        }
    )
    assert parsed_acc_opt is not None
    ok_acc_opt, rej_acc_opt = is_valid_xbox_key_listing(
        xbox_title="Warhammer 40,000: Space Marine 2",
        xbox_edition="Standard",
        listing_title=parsed_acc_opt["title"],
        listing_description=parsed_acc_opt["description"],
        options=parsed_acc_opt["options"],
        options_text=parsed_acc_opt["options_text"],
    )
    assert ok_acc_opt is False
    assert rej_acc_opt in ("rejected_options_account", "rejected_description_keyword")

    # 5. Remastered title vs Complete Edition header in description (#5697709)
    ok_5697709, rej_5697709 = is_valid_xbox_key_listing(
        xbox_title="The Witcher 3: Wild Hunt — Remastered",
        xbox_edition="Standard",
        listing_title="The Witcher 3: Wild Hunt — Remastered XBOX Key",
        listing_description="✅ The Witcher 3: Wild Hunt – Complete Edition\nType: Digital Key",
    )
    assert ok_5697709 is False
    assert rej_5697709 == "edition_mismatch"

    # 6. Clean-titled key inside Xbox Code facet (#5646372 FreshKeys) + optional checkbox passes
    ok_clean, rej_clean = is_valid_xbox_key_listing(
        xbox_title="ARC Raiders",
        xbox_edition="Standard",
        listing_title="ARC Raiders",
        listing_description="ARC Raiders Platforms: PC, Xbox Series X|S. Type: Digital Key",
        options=[{"id": 99, "type": "checkbox", "label": "Activate key", "required": 0, "variants": [{"text": "Yes", "default": 0}]}],
        from_xbox_code_facet=True,
    )
    assert ok_clean is True, rej_clean

    # Bilingual currency digit trap rejects in prefilter
    ok_tok, rej_tok = _prefilter_search_item(
        {
            "id": 5518443,
            "name": "Игровая валюта ARC Raiders - Токены (XBOX + PC)",
            "name_eng": "ARC Raiders 500 1150 Raider Tokens XBOX + PC",
        },
        xbox_title="ARC Raiders",
        target_edition="Standard",
        match_edition=True,
    )
    assert ok_tok is False
    assert rej_tok == "title_or_dlc_mismatch"

    # 7. Editions & trailing stopword cleanup
    assert extract_edition("Battlefield 1 Revolution Xbox Key") == "Revolution"
    assert extract_edition("LEGO Star Wars Galactic Edition Xbox Key") == "Galactic"
    assert extract_edition("Warhammer 40,000 Space Marine 2 Ultra Edition Xbox") == "Ultra"
    assert editions_match("Standard", "ARC Raiders Standart Edition XBOX Key") is True
    assert editions_match("Standard", "Call of Duty Black Ops 6 Cross-Gen Bundle Digital Version") is True
    assert strip_edition_markers("Mafia: The Definitive Edition") == "Mafia"
    assert strip_edition_markers("NBA 2K26 & Cross-Gen Edition") == "NBA 2K26"
    assert strip_edition_markers("The Witcher 3: Wild Hunt") == "The Witcher 3 Wild Hunt"


@pytest.mark.asyncio
async def test_option_c_hybrid_suggest_facets_list2_retval5_and_hidden_sales_cache(db):
    """
    Verify full Option C pipeline & ScannerService integration:
      - suggest.ashx resolves id_cb=1700 -> /games/product/1700 picks id_c=11090 (excluding DLC/Accounts)
      - block_goods_category_2.asp yields clean-titled #5646372 ("ARC Raiders", $15.75)
      - Cataloguer merges extra listing #5493519 ("ARC Raiders Activation", options email/pass)
      - list2 filters OOS (#5999999) before /data fetches
      - /data retries once on retval=5 throttling and rejects #5493519 via options inspection
      - Hidden sales (sales_count=-1) does not subtract from total competitor liquidity
      - ScannerService persists SystemSetting('PLATI_COMP_CACHE:{xbox_product_id}')
    """
    from src.modules.market_scanner.repricer import parse_plati_comp_cache, plati_comp_cache_key

    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    data_calls: dict[int, int] = {}

    game_page_html = """
    <div id="cat_selector">
      <input class="id_c_radios" type="radio" name="ID_C" value="11090" data-name="Xbox Code Standard Edition" />
      <input class="id_c_radios" type="radio" name="ID_C" value="11969" data-name="Xbox Code DLC" />
      <input class="id_c_radios" type="radio" name="ID_C" value="11344" data-name="Xbox Accounts" />
    </div>
    """
    block_html = (
        '2|15|16|<li class="section-list__item">'
        '<a class="card" href="/itm/arc-raiders/5646372" title="ARC Raiders" product_id="5646372">'
        '<span class="title-bold">15.75&nbsp;$</span></a></li>'
        '<li class="section-list__item">'
        '<a class="card" href="/itm/arc-raiders/5968358" title="ARC Raiders" product_id="5968358">'
        '<span class="title-bold">15.87&nbsp;$</span></a></li>'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "xbox.com/en-US/games/browse" in url_str and "Price=OnSale" in url_str:
            return httpx.Response(200, json={"Items": [{"Id": "9NARCRAIDERS"}]})
        if "xbox.com/en-US/games/browse" in url_str:
            return httpx.Response(200, json={"Items": []})
        if "displaycatalog.mp.microsoft.com" in url_str:
            return httpx.Response(
                200,
                json={
                    "Products": [
                        make_dc_product(
                            product_id="9NARCRAIDERS",
                            title="ARC Raiders",
                            list_price=10.00,
                            msrp=39.99,
                            end_date=(now + timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        )
                    ]
                },
            )
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(
                200,
                json=[{"type": "Games", "name": "ARC Raiders", "link": "/games/arc-raiders/1700/"}],
            )
        if "/games/product/1700" in url_str:
            return httpx.Response(200, text=game_page_html)
        if "/asp/block_goods_category_2.asp" in url_str:
            assert request.url.params.get("id_c") == "11090"
            return httpx.Response(200, text=block_html)
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "content": {
                        "items": [
                            {
                                "product_id": 5493519,
                                "name": [{"locale": "en-US", "value": "ARC Raiders Xbox Key"}],
                                "price": 14.00,
                                "currency": "USD",
                                "total_sales": 20,
                                "seller_id": 888,
                            },
                            {
                                "product_id": 5999999,
                                "name": [{"locale": "en-US", "value": "ARC Raiders Xbox Key OOS"}],
                                "price": 13.00,
                                "currency": "USD",
                                "total_sales": 5,
                                "seller_id": 889,
                            },
                        ]
                    },
                },
            )
        if "/api/products/list2" in url_str:
            return httpx.Response(
                200,
                json=[
                    {"id": 5999999, "id_seller": 889, "name": "ARC Raiders Xbox Key OOS", "price_usd": 13.00, "in_stock": 0},
                    {"id": 5493519, "id_seller": 888, "name": "ARC Raiders Xbox Key", "info": "Official Xbox Key", "price_usd": 14.00, "in_stock": 1},
                    {"id": 5646372, "id_seller": 701, "name": "ARC Raiders", "info": "Platforms: Xbox Series X|S. Digital Key.", "price_usd": 15.75, "in_stock": 1, "cnt_sell": 10},
                    {"id": 5968358, "id_seller": 702, "name": "ARC Raiders", "info": "Platforms: Xbox Series X|S. Digital Key.", "price_usd": 15.87, "in_stock": 1, "cnt_sell_hidden": 1},
                ],
            )
        if "/api/products/" in url_str and "/data" in url_str:
            pid = int(url_str.split("/api/products/")[1].split("/data")[0])
            data_calls[pid] = data_calls.get(pid, 0) + 1
            if pid == 5493519:
                detail = make_digiseller_detail(product_id=5493519, name="ARC Raiders Xbox Key", price_usd="14.00", sells=20, seller_id=888, info="Official Xbox Key")
                detail["product"]["options"] = [{"id": 1, "type": "text", "label": "Email Xbox profile", "required": 1}]
                return httpx.Response(200, json=detail)
            if pid == 5646372 and data_calls[pid] == 1:
                # Simulate transient retval=5 rate-limit -> analyzer retries once cleanly!
                return httpx.Response(200, json={"retval": 5, "retdesc": "Too many requests"})
            if pid == 5646372:
                return httpx.Response(
                    200,
                    json=make_digiseller_detail(
                        product_id=5646372,
                        name="ARC Raiders",
                        price_usd="15.75",
                        sells=10,
                        seller_id=701,
                        seller_name="FreshKeys",
                        info="Platforms: PC, Xbox Series X|S. Type: Digital Activation Key.",
                    ),
                )
            if pid == 5968358:
                hidden_det = make_digiseller_detail(
                    product_id=5968358,
                    name="ARC Raiders",
                    price_usd="15.87",
                    sells=0,
                    seller_id=702,
                    seller_name="Pepogames12",
                    info="Platforms: PC, Xbox Series X|S. Type: Digital Activation Key.",
                )
                hidden_det["product"]["statistics"]["sales_hidden"] = 1
                return httpx.Response(200, json=hidden_det)
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        service = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client, min_delay_s=0.0),
            plati_analyzer=PlatiAnalyzer(http_client, min_delay_s=0.0),
            min_competitor_sales=10,
        )
        async with db() as session:
            result = await service.run_scan_cycle(session, now=now)
            await session.commit()
            cache_row = await session.get(SystemSetting, plati_comp_cache_key("9NARCRAIDERS"))

    assert 5999999 not in data_calls  # Filtered by list2 in_stock=0
    assert data_calls.get(5646372) == 2  # Retried once on retval=5
    assert len(result.opportunities) == 1
    opp = result.opportunities[0]
    assert opp.lowest_plati_key_price_usd == pytest.approx(15.75)
    assert opp.competitor_product_id == "5646372"
    # Total sales = max(0, 10) + max(0, -1) == 10 (hidden -1 never subtracts from liquidity!)
    assert opp.competitor_sales_count == 10
    assert cache_row is not None
    parsed_cache = parse_plati_comp_cache(cache_row.value)
    assert parsed_cache is not None
    assert parsed_cache["id_cb"] == 1700
    assert parsed_cache["id_cs"] == [11090]
    assert parsed_cache["competitor_pids"] == [5646372, 5968358]


@pytest.mark.asyncio
async def test_gta6_ultimate_plural_xbox_codes_facet_suggest_aliases_and_xboxigri(monkeypatch):
    """
    Regression for Live Issue #2 (GTA VI Ultimate Edition):
      1. Plural ``Xbox Codes`` / ``Xbox Codes Ultimate Edition`` facets match while
         ``Xbox Codes Ultimate Edition Upgrade`` & ``Xbox Codes DLC`` are excluded.
      2. ``_resolve_game_category`` tries ``Grand Theft Auto 6`` / ``GTA 6`` aliases
         if ``Grand Theft Auto VI`` returns no ``Games`` entry.
      3. ``xboxigri`` (#6424225, ``"Grand Theft Auto VI Ultimate Edition XBOX"`` @ $84.83,
         no literal ``"KEY"`` in title) is accepted as #1 while own listing #6420751
         (``DIGISELLER_SELLER_ID=1460977``) is excluded.
    """
    from src.modules.market_scanner.plati_analyzer import _select_matching_xbox_facets

    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)

    facets = [
        (16587, "PSN Codes"),
        (16588, "PSN Codes Ultimate Edition"),
        (13656, "Xbox Codes"),
        (16834, "Xbox Codes DLC"),
        (13657, "Xbox Codes Ultimate Edition"),
        (13658, "Xbox Codes Ultimate Edition Upgrade"),
        (16809, "Xbox Accounts"),
    ]
    assert _select_matching_xbox_facets(facets, target_edition="Ultimate", match_edition=True) == [13657]
    assert _select_matching_xbox_facets(facets, target_edition="Standard", match_edition=True) == [13656]

    suggest_queries: list[str] = []
    game_html = """
    <div id="cat_selector">
      <input class="id_c_radios" type="radio" name="ID_C" value="13656" data-name="Xbox Codes" />
      <input class="id_c_radios" type="radio" name="ID_C" value="13657" data-name="Xbox Codes Ultimate Edition" />
      <input class="id_c_radios" type="radio" name="ID_C" value="13658" data-name="Xbox Codes Ultimate Edition Upgrade" />
    </div>
    """
    block_html = (
        '3|84.83|86.84|<li class="section-list__item">'
        '<a class="card" href="/itm/gta6/6424225" title="Grand Theft Auto VI Ultimate Edition XBOX" product_id="6424225">'
        '<span class="title-bold">84.83&nbsp;$</span></a></li>'
        '<li class="section-list__item">'
        '<a class="card" href="/itm/gta6/5958117" title="Grand Theft Auto VI Ultimate XBOX SERIES XS KEY" product_id="5958117">'
        '<span class="title-bold">85.90&nbsp;$</span></a></li>'
        '<li class="section-list__item">'
        '<a class="card" href="/itm/gta6/6420751" title="Grand Theft Auto VI (GTA 6) Xbox Series X|S Ultimate Edition KEY" product_id="6420751">'
        '<span class="title-bold">86.84&nbsp;$</span></a></li>'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            q = request.url.params.get("q") or ""
            suggest_queries.append(q)
            if q == "Grand Theft Auto 6":
                return httpx.Response(
                    200,
                    json=[{"type": "Games", "name": "Grand Theft Auto VI", "link": "/games/grand-theft-auto-vi/2027/"}],
                )
            return httpx.Response(200, json=[])
        if "/games/product/2027" in url_str:
            return httpx.Response(200, text=game_html)
        if "/asp/block_goods_category_2.asp" in url_str:
            assert request.url.params.get("id_c") == "13657"
            return httpx.Response(200, text=block_html)
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(200, json=make_cataloguer_payload([]))
        if "/api/products/list2" in url_str:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 6424225,
                        "id_seller": 804316,
                        "name": "Grand Theft Auto VI Ultimate Edition XBOX",
                        "info": "Product Type: Code. Activate at xbox.com/redeem.",
                        "price_usd": 84.83,
                        "in_stock": 1,
                        "cnt_sell": 0,
                    },
                    {
                        "id": 5958117,
                        "id_seller": 322612,
                        "name": "Grand Theft Auto VI Ultimate XBOX SERIES XS KEY",
                        "info": "Official 25-digit Xbox key.",
                        "price_usd": 85.90,
                        "in_stock": 1,
                        "cnt_sell": 15,
                    },
                    {
                        "id": 6420751,
                        "id_seller": 1460977,
                        "name": "Grand Theft Auto VI (GTA 6) Xbox Series X|S Ultimate Edition KEY",
                        "info": "Own seller listing",
                        "price_usd": 86.84,
                        "in_stock": 1,
                    },
                ],
            )
        if "/api/products/6424225/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=6424225,
                    name="Grand Theft Auto VI Ultimate Edition XBOX",
                    price_usd="84.83",
                    sells=0,
                    seller_id=804316,
                    seller_name="xboxigri",
                    info="Product Type: Code. Enter the key at xbox.com/en-us/redeem.",
                ),
            )
        if "/api/products/5958117/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=5958117,
                    name="Grand Theft Auto VI Ultimate XBOX SERIES XS KEY",
                    price_usd="85.90",
                    sells=15,
                    seller_id=322612,
                    seller_name="NeMeNi",
                    info="Official 25-digit Xbox key.",
                ),
            )
        if "/api/products/6420751/data" in url_str:
            raise AssertionError("Own seller listing #6420751 must be excluded before /data fetch")
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        analyzer = PlatiAnalyzer(client, min_delay_s=0.0)
        results = await analyzer.find_key_competitors(
            "Grand Theft Auto VI: Ultimate Edition",
            edition="Ultimate",
        )

    assert "Grand Theft Auto VI" in suggest_queries
    assert "Grand Theft Auto 6" in suggest_queries
    assert [r.product_id for r in results] == [6424225, 5958117]
    assert results[0].seller_name == "xboxigri"
    assert results[0].price_usd == Decimal("84.83")
    assert all(r.product_id != 6420751 for r in results)


@pytest.mark.asyncio
async def test_collection_bundle_games_destiny2_gamingparadise_and_dlc_guard():
    """
    Regression for Live Issue #3 (Collection / Bundle false DLC rejection):
      1. When target title contains Collection/Complete/Bundle/Trilogy/Anthology,
         descriptions mentioning expansion/dlc/add-on/PRODUCT TYPE - ADD-ON are allowed.
      2. Base-game targets STILL reject PRODUCT TYPE - ADD-ON & standalone DLC packs,
         and Collection targets STILL reject standalone DLC titles and distinct
         collections (Armory Collection / Legacy Collection).
      3. ``Destiny 2: The Collection`` resolves ``/games/destiny-2/684/`` + stopword-free
         Cataloguer fallback to find ``GamingParadise`` (#6214066 @ $16.04) ahead of
         ``LMAO_94`` ($20.00).
    """
    # 1. Unit checks on description DLC tolerance for Collection/Complete/Bundle/Trilogy/Anthology
    from src.modules.market_scanner._editions import extract_edition

    for col_title in (
        "Destiny 2: The Collection",
        "BioShock: The Collection",
        "The Witcher 3: Wild Hunt — Complete Edition",
        "Metro Saga Bundle",
        "Mafia: Trilogy",
        "The Dark Pictures Anthology",
    ):
        ok_col, reason_col = is_valid_xbox_key_listing(
            xbox_title=col_title,
            xbox_edition=extract_edition(col_title),
            listing_title=f"{col_title} XBOX SERIES S|X KEY",
            listing_description=(
                "PRODUCT TYPE - ADD-ON. This expansion collection includes every DLC and add-on. "
                "25-digit official Xbox key."
            ),
            seller_id=999001,
        )
        assert ok_col is True, f"{col_title!r} should allow expansion/add-on description, got {reason_col}"

    # Standalone DLC title or currency description must still fail on Collection target
    for bad_title, bad_desc in [
        ("Destiny 2: The Collection Bundle DLC XBOX Key", "25-digit Xbox key"),
        ("Destiny 2: Armory Collection XBOX ONE / X|S KEY", "25-digit Xbox key"),
        ("Destiny 2: Legacy Collection XBOX ONE X|S Key", "25-digit Xbox key"),
        ("Destiny 2: The Collection XBOX Key", "PRODUCT TYPE: Currency. 1000 Silver."),
    ]:
        ok_bad, _ = is_valid_xbox_key_listing(
            xbox_title="Destiny 2: The Collection",
            xbox_edition="Standard",
            listing_title=bad_title,
            listing_description=bad_desc,
            seller_id=999002,
        )
        assert ok_bad is False, f"Must reject {bad_title!r} / {bad_desc!r}"

    # Base game target still rejects PRODUCT TYPE - ADD-ON and standalone DLC
    ok_base_addon, _ = is_valid_xbox_key_listing(
        xbox_title="The Witcher 3: Wild Hunt",
        xbox_edition="Standard",
        listing_title="The Witcher 3: Wild Hunt Xbox Key",
        listing_description="PRODUCT TYPE - ADD-ON. Requires the base game.",
        seller_id=999003,
    )
    assert ok_base_addon is False

    # 2. Full Option C pipeline for Destiny 2: The Collection -> GamingParadise $16.04 #1
    cat_queries: list[str] = []
    game_html = """
    <div id="cat_selector">
      <input class="id_c_radios" type="radio" name="ID_C" value="3540" data-name="Xbox Code" />
      <input class="id_c_radios" type="radio" name="ID_C" value="3719" data-name="DLC Xbox Code" />
    </div>
    """
    block_html = (
        '3|10.74|20.00|<li class="section-list__item">'
        '<a class="card" href="/itm/d2/4402193" title="Destiny 2: Armory Collection XBOX ONE / X|S KEY" product_id="4402193">'
        '<span class="title-bold">10.74&nbsp;$</span></a></li>'
        '<li class="section-list__item">'
        '<a class="card" href="/itm/d2/6214066" title="Destiny 2: The Collection XBOX SERIES S|X + ONE KEY" product_id="6214066">'
        '<span class="title-bold">16.04&nbsp;$</span></a></li>'
        '<li class="section-list__item">'
        '<a class="card" href="/itm/d2/5933598" title="Destiny 2: The Collection XBOX ONE|SERIES XS KEY" product_id="5933598">'
        '<span class="title-bold">20.00&nbsp;$</span></a></li>'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            q = request.url.params.get("q") or ""
            if q == "Destiny 2":
                return httpx.Response(
                    200,
                    json=[{"type": "Games", "name": "Destiny 2", "link": "/games/destiny-2/684/"}],
                )
            return httpx.Response(200, json=[])
        if "/games/product/684" in url_str:
            return httpx.Response(200, text=game_html)
        if "/asp/block_goods_category_2.asp" in url_str:
            return httpx.Response(200, text=block_html)
        if "/cataloguer/front/products" in url_str:
            pname = request.url.params.get("productName") or ""
            cat_queries.append(pname)
            if pname == "Destiny 2 Collection":
                return httpx.Response(
                    200,
                    json=make_cataloguer_payload(
                        [
                            {
                                "id": 6214066,
                                "name": "Destiny 2: Коллекция XBOX SERIES S|X + ONE КЛЮЧ",
                                "name_eng": "Destiny 2: The Collection XBOX SERIES S|X + ONE KEY",
                                "price_usd": "16.04",
                                "id_seller": 1202090,
                            },
                            {
                                "id": 5933598,
                                "name": "Destiny 2: The Collection XBOX ONE|SERIES XS KEY",
                                "price_usd": "20.00",
                                "id_seller": 278387,
                            },
                        ]
                    ),
                )
            return httpx.Response(
                200,
                json=make_cataloguer_payload(
                    [
                        {
                            "id": 5933598,
                            "name": "Destiny 2: The Collection XBOX ONE|SERIES XS KEY",
                            "price_usd": "20.00",
                            "id_seller": 278387,
                        }
                    ]
                ),
            )
        if "/api/products/list2" in url_str:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 6214066,
                        "id_seller": 1202090,
                        "name": "Destiny 2: The Collection XBOX SERIES S|X + ONE KEY",
                        "info": "Digital key for Destiny 2: The Collection expansion bundle.",
                        "price_usd": 16.04,
                        "in_stock": 1,
                        "cnt_sell": 5,
                    },
                    {
                        "id": 5933598,
                        "id_seller": 278387,
                        "name": "Destiny 2: The Collection XBOX ONE|SERIES XS KEY",
                        "info": "Official key for Destiny 2: The Collection.",
                        "price_usd": 20.00,
                        "in_stock": 1,
                        "cnt_sell": 20,
                    },
                ],
            )
        if "/api/products/6214066/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=6214066,
                    name="Destiny 2: The Collection XBOX SERIES S|X + ONE KEY",
                    price_usd="16.04",
                    sells=5,
                    seller_id=1202090,
                    seller_name="GamingParadise",
                    info="Code: Destiny 2: The Collection. Includes all Destiny 2 expansions and add-on packs.",
                ),
            )
        if "/api/products/5933598/data" in url_str:
            return httpx.Response(
                200,
                json=make_digiseller_detail(
                    product_id=5933598,
                    name="Destiny 2: The Collection XBOX ONE|SERIES XS KEY",
                    price_usd="20.00",
                    sells=20,
                    seller_id=278387,
                    seller_name="LMAO_94",
                    info="Official key for Destiny 2: The Collection.",
                ),
            )
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        analyzer = PlatiAnalyzer(client, min_delay_s=0.0)
        results = await analyzer.find_key_competitors("Destiny 2: The Collection", edition="Standard")

    assert "Destiny 2 Collection" in cat_queries
    assert [r.product_id for r in results] == [6214066, 5933598]
    assert results[0].seller_name == "GamingParadise"
    assert results[0].price_usd == Decimal("16.04")


@pytest.mark.asyncio
async def test_rate_limited_http_client_purges_non_ascii_cookies_and_sanitizes_headers():
    """
    Regression for live UnicodeEncodeError crash:
      1. A response setting a cookie containing U+2019 (e.g. ``Assassin’s Creed``) or a
         non-ASCII cookie name is purged from ``client.cookies.jar`` while valid ASCII
         cookies like ``__ddg1_`` remain intact.
      2. A subsequent request succeeds without ``UnicodeEncodeError`` and still sends ``__ddg1_``.
      3. Non-ASCII header values passed to ``_request()`` are sanitized cleanly.
    """
    from src.modules.market_scanner._http import RateLimitedHttpClient

    captured_requests: list[tuple[str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        captured_requests.append((url_str, dict(request.headers)))
        if url_str.endswith("/first"):
            return httpx.Response(
                200,
                text="ok-first",
                headers=[
                    (b"set-cookie", "last_game=Assassin\u2019s Creed; Path=/".encode("utf-8")),
                    (b"set-cookie", "имя_куки=ascii_val; Path=/".encode("utf-8")),
                    (b"set-cookie", b"__ddg1_=valid_ddg_token_123; Path=/"),
                ],
            )
        return httpx.Response(200, text="ok-second")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        rate_http = RateLimitedHttpClient(client, min_delay_s=0.0, max_retries=0)

        resp1 = await rate_http.get("https://plati.market/first")
        assert resp1.status_code == 200
        remaining_names = [cookie.name for cookie in client.cookies.jar]
        assert remaining_names == ["__ddg1_"]

        # Simulate a stale non-ASCII cookie injected directly before the next request
        client.cookies.set("stale_unicode", "Red Dead\u2019s Redemption", domain="plati.market", path="/")

        resp2 = await rate_http.get(
            "https://plati.market/second",
            headers={"X-Game-Title": "Assassin\u2019s Creed \u201cDeluxe\u201d \u2014 Тест"},
        )
        assert resp2.status_code == 200

    assert len(captured_requests) == 2
    _, second_headers = captured_requests[1]
    assert "__ddg1_=valid_ddg_token_123" in second_headers.get("cookie", "")
    assert "stale_unicode" not in second_headers.get("cookie", "")
    assert "last_game" not in second_headers.get("cookie", "")
    sanitized_game_hdr = second_headers["x-game-title"]
    sanitized_game_hdr.encode("ascii")  # strictly ASCII
    assert "Assassin's Creed \"Deluxe\" -" in sanitized_game_hdr


@pytest.mark.asyncio
async def test_pause_reason_persistence_and_auto_reactivation(db, monkeypatch):
    """
    Verify:
      1. Automatic pause persists LISTING_PAUSE_REASON:{pid} JSON.
      2. check_and_reactivate_paused_listings reactivates only when ALL 3 safety gates
         pass (Runway > 6h, Account Coverage, Tiered Profit & >= breakeven), clears
         the pause reason, sets listing active, and sends Telegram alert.
      3. Listings failing runway (<=6h), balance coverage, margin (<$1.25 for $20-$50), or having
         reason='negative_margin' / manual pause stay inactive.
      4. LAST_REACTIVATION_CHECK enforces a 10-minute idle cooldown unless bypassed.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import XboxGameData
    from src.db.models import MSAccountStatus
    from src.modules.market_scanner.scanner_service import (
        LAST_REACTIVATION_CHECK_KEY,
        check_and_reactivate_paused_listings,
        check_expiry_and_profit_guard,
        listing_pause_reason_key,
        parse_listing_pause_reason,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 987654321)

    now = datetime(2026, 12, 11, 1, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        session.add(
            MSAccount(
                email="reactivate@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=45.00,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NFC27ULTIM1",
                    title="FC 27 Ultimate",
                    edition="Ultimate",
                    us_list_price_usd=99.99,
                    us_sale_price_usd=39.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(minutes=30),  # initially < 45m shutoff
                ),
                XboxGame(
                    product_id="9NSHORT6H002",
                    title="Short Runway Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(hours=1),  # <= 2h
                ),
                XboxGame(
                    product_id="9NLOWBAL0003",
                    title="Too Expensive Game",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=55.00,  # > $45 MS balance
                    is_on_sale=True,
                    sale_end_at=now + timedelta(hours=48),
                ),
                XboxGame(
                    product_id="9NTHINMRG004",
                    title="Thin Margin Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=30.00,  # cost $21 -> sell $22.40 * 0.95 = $21.28 -> profit $0.28 < $0.75
                    is_on_sale=True,
                    sale_end_at=now + timedelta(hours=48),
                ),
                XboxGame(
                    product_id="9NNEGMARG005",
                    title="Neg Margin Game",
                    edition="Standard",
                    us_list_price_usd=40.00,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(hours=48),
                ),
                XboxGame(
                    product_id="9NMANUAL0006",
                    title="Manual Paused Game",
                    edition="Standard",
                    us_list_price_usd=40.00,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(hours=48),
                ),
            ]
        )
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6496210,
                    xbox_product_id="9NFC27ULTIM1",
                    current_price_usd=36.00,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6496211,
                    xbox_product_id="9NSHORT6H002",
                    current_price_usd=22.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6496212,
                    xbox_product_id="9NLOWBAL0003",
                    current_price_usd=50.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6496213,
                    xbox_product_id="9NTHINMRG004",
                    current_price_usd=22.40,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6496214,
                    xbox_product_id="9NNEGMARG005",
                    current_price_usd=20.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6496215,
                    xbox_product_id="9NMANUAL0006",
                    current_price_usd=20.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 6496211, reason="sale_expired", xbox_product_id="9NSHORT6H002", paused_at=now
        )
        await save_listing_pause_reason(
            session, 6496212, reason="low_balance", xbox_product_id="9NLOWBAL0003", paused_at=now
        )
        await save_listing_pause_reason(
            session, 6496213, reason="sale_expired", xbox_product_id="9NTHINMRG004", paused_at=now
        )
        await save_listing_pause_reason(
            session, 6496214, reason="retired_dead", xbox_product_id="9NNEGMARG005", paused_at=now
        )
        await session.commit()

    # Step 1: check_expiry_and_profit_guard pauses 6496210 for sale_expiring_soon & persists pause reason
    from sqlalchemy import select as sa_select

    async with db() as session:
        alerts = await check_expiry_and_profit_guard(session, now=now)
        assert any(a.digiseller_product_id == 6496210 and a.reason == "sale_expiring_soon" for a in alerts)
        l_fc = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6496210)
        )
        assert l_fc is not None
        l_fc.is_active = False
        await save_listing_pause_reason(
            session, 6496210, reason="sale_expiring_soon", xbox_product_id="9NFC27ULTIM1", paused_at=now
        )
        row = await session.get(SystemSetting, listing_pause_reason_key(6496210))
        parsed = parse_listing_pause_reason(row.value if row else None)
        assert parsed is not None
        assert parsed["reason"] == "sale_expiring_soon"
        assert parsed["xbox_product_id"] == "9NFC27ULTIM1"
        await session.commit()

    # Step 2: Xbox renews FC 27 Ultimate sale for 7 days at $39.99
    live_xbox_map = {
        "9NFC27ULTIM1": XboxGameData(
            product_id="9NFC27ULTIM1",
            title="FC 27 Ultimate",
            edition="Ultimate",
            us_list_price_usd=Decimal("99.99"),
            us_sale_price_usd=Decimal("39.99"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=7),
            is_giftable=True,
        ),
        "9NSHORT6H002": XboxGameData(
            product_id="9NSHORT6H002",
            title="Short Runway Game",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("20.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(hours=1),  # <= 2h runway fails Gate 1
            is_giftable=True,
        ),
        "9NLOWBAL0003": XboxGameData(
            product_id="9NLOWBAL0003",
            title="Too Expensive Game",
            edition="Standard",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("55.00"),  # > $45 MS balance fails Gate 2
            is_on_sale=True,
            sale_end_at=now + timedelta(hours=48),
            is_giftable=True,
        ),
        "9NTHINMRG004": XboxGameData(
            product_id="9NTHINMRG004",
            title="Thin Margin Game",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("30.00"),  # Net profit $0.28 < $0.75 fails Gate 3
            is_on_sale=True,
            sale_end_at=now + timedelta(hours=48),
            is_giftable=True,
        ),
    }

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        side_effect=lambda pid: live_xbox_map.get(pid)
    )
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})
    mock_digi.update_prices_bulk = None
    mock_digi.get_bulk_products_info = AsyncMock(return_value={})
    mock_digi.list_seller_products = None
    mock_bot = MagicMock()
    mock_bot.send_message = AsyncMock()
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)

    async with db() as session:
        summary = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=5),
        )
        await session.commit()

    assert summary["checked_count"] == 4  # ignores retired_dead (6496214) and manual (6496215)
    assert summary["reactivated_product_ids"] == [6496210]
    mock_digi.set_product_active.assert_awaited_once_with(6496210, True)
    mock_bot.send_message.assert_awaited_once()
    sent_text = (
        mock_bot.send_message.call_args.kwargs.get("text")
        or (mock_bot.send_message.call_args.args[1] if len(mock_bot.send_message.call_args.args) > 1 else "")
    )
    assert "Auto-Reactivated Listing #6496210" in sent_text

    async with db() as session:
        async def _get_listing(pid: int) -> DigisellerListing:
            row = await session.scalar(
                sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None
            return row

        assert (await _get_listing(6496210)).is_active is True
        assert await session.get(SystemSetting, listing_pause_reason_key(6496210)) is None
        assert (await _get_listing(6496211)).is_active is False
        assert (await _get_listing(6496212)).is_active is False
        assert (await _get_listing(6496213)).is_active is False
        assert (await _get_listing(6496214)).is_active is False
        assert (await _get_listing(6496215)).is_active is False
        assert await session.get(SystemSetting, LAST_REACTIVATION_CHECK_KEY) is not None

        # Step 3: Calling again within 10 minutes (when remaining_paused == 0) is rate-limited
        rate_limited = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=10),
        )
        assert rate_limited["skipped_rate_limited"] is True


@pytest.mark.asyncio
async def test_xbox_catalog_fetch_expanded_catalog_feeds():
    """
    Verify XboxCatalogClient.fetch_expanded_catalog queries Deal, TopPaid, New,
    ComingSoon, and MostPlayed collections from reco-public, deduplicates, filters
    to giftable SKUs >= $9.99, and falls back to browse feeds when reco-public fails.
    """
    from src.modules.market_scanner.xbox_catalog import (
        EXPANDED_CATALOG_COLLECTIONS,
        XboxCatalogClient,
    )

    reco_calls: list[str] = []
    products_by_id = {
        "9NDEAL000001": make_dc_product(
            product_id="9NDEAL000001", title="Big Sale Game", list_price=24.99, msrp=49.99
        ),
        "9NPREORDER02": make_dc_product(
            product_id="9NPREORDER02", title="AAA Preorder Title", list_price=69.99, msrp=69.99
        ),
        "9NNEWGAME003": make_dc_product(
            product_id="9NNEWGAME003", title="Fresh Release Game", list_price=59.99, msrp=59.99
        ),
        "9NCHEAPDLC04": make_dc_product(
            product_id="9NCHEAPDLC04", title="Cheap Pack", list_price=4.99, msrp=4.99
        ),
        "9NNONGIFT005": make_dc_product(
            product_id="9NNONGIFT005", title="Non Giftable", list_price=29.99, msrp=29.99, is_giftable=False
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "reco-public.rec.mp.microsoft.com" in url:
            reco_calls.append(url)
            if "/Deal" in url:
                return httpx.Response(200, json={"Items": [{"Id": "9NDEAL000001"}, {"Id": "9NCHEAPDLC04"}]})
            if "/ComingSoon" in url:
                return httpx.Response(200, json={"Items": [{"Id": "9NPREORDER02"}]})
            if "/New" in url:
                return httpx.Response(200, json={"Items": [{"Id": "9NNEWGAME003"}, {"Id": "9NDEAL000001"}]})
            if "/MostPlayed" in url:
                return httpx.Response(200, json={"Items": [{"Id": "9NNONGIFT005"}]})
            return httpx.Response(200, json={"Items": []})
        if "displaycatalog.mp.microsoft.com" in url:
            return httpx.Response(200, json={"Products": list(products_by_id.values())})
        return httpx.Response(200, json={"Items": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        xc = XboxCatalogClient(client, min_delay_s=0.0)
        expanded = await xc.fetch_expanded_catalog(min_price_usd=Decimal("9.99"), max_items=50)

    assert len(reco_calls) == len(EXPANDED_CATALOG_COLLECTIONS)
    pids = [g.product_id for g in expanded]
    assert set(pids) == {"9NDEAL000001", "9NPREORDER02", "9NNEWGAME003"}
    assert "9NCHEAPDLC04" not in pids  # < $9.99 filtered out
    assert "9NNONGIFT005" not in pids  # non-giftable filtered out
    # Full-price & pre-order non-discounted games are included
    assert any(g.product_id == "9NPREORDER02" and not g.is_on_sale for g in expanded)

    # Fallback path: reco-public fails -> falls back cleanly to browse feeds
    def fallback_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "reco-public.rec.mp.microsoft.com" in url:
            raise httpx.ConnectError("DNS retired")
        if "xbox.com/en-US/games/browse" in url:
            return httpx.Response(200, json={"Items": [{"Id": "9NPREORDER02"}]})
        if "displaycatalog.mp.microsoft.com" in url:
            return httpx.Response(200, json={"Products": [products_by_id["9NPREORDER02"]]})
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(fallback_handler)) as client2:
        xc2 = XboxCatalogClient(client2, min_delay_s=0.0)
        fallback_games = await xc2.fetch_expanded_catalog(max_items=20)
    assert [g.product_id for g in fallback_games] == ["9NPREORDER02"]


def test_xbox_dlc_upgrade_demo_guard_preserves_full_game_bundles():
    """
    Verify Task 4:
      - Rejects Edition Upgrades, Add-Ons Bundles, Expansion-only Bundles without a primary
        base game SKU, Demos (Properties.IsDemo=True), and 'requires the base game' items.
      - Preserves genuine full-game editions/bundles (e.g. FF VII REBIRTH Digital Deluxe Edition
        with BundledSkus IsPrimary=True, and RDR2 Ultimate Edition).
    """
    from src.core.schemas import XboxGameData
    from src.modules.market_scanner.xbox_catalog import (
        _score_xbox_match,
        is_dlc_or_upgrade_product,
        parse_displaycatalog_product,
    )

    # 1. Valid full-game bundle (9P83GXG3SMZM pattern): BundledSkus contains IsPrimary=True base game
    ff7_deluxe = make_dc_product(
        product_id="9P83GXG3SMZM",
        title="FINAL FANTASY VII REBIRTH Digital Deluxe Edition",
        list_price=10.49,
        msrp=69.99,
    )
    ff7_deluxe["DisplaySkuAvailabilities"][0]["Sku"]["Properties"]["BundledSkus"] = [
        {"BigId": "9NP9F7WWKRP1", "IsPrimary": True},
        {"BigId": "9P9EXTRA0001", "IsPrimary": False},
    ]
    assert is_dlc_or_upgrade_product(ff7_deluxe) is False
    parsed_ff7 = parse_displaycatalog_product(ff7_deluxe)
    assert parsed_ff7 is not None and parsed_ff7.product_id == "9P83GXG3SMZM"

    # 2. Valid RDR2 Ultimate Edition pattern: IsBundle with Edition suffix (not Upgrade/Bundle)
    rdr2_ult = make_dc_product(
        product_id="9PH339L3Z99C",
        title="Red Dead Redemption 2: Ultimate Edition",
        list_price=99.99,
        msrp=99.99,
    )
    rdr2_ult["DisplaySkuAvailabilities"][0]["Sku"]["Properties"]["IsBundle"] = True
    rdr2_ult["DisplaySkuAvailabilities"][0]["Sku"]["Properties"]["BundledSkus"] = [
        {"BigId": "9NBASE0001", "IsPrimary": False},
        {"BigId": "9NDLC00002", "IsPrimary": False},
    ]
    assert is_dlc_or_upgrade_product(rdr2_ult) is False
    assert parse_displaycatalog_product(rdr2_ult) is not None

    # 3. Digital Deluxe Edition Upgrade -> REJECTED
    ff7_upgrade = make_dc_product(
        product_id="9P2M3CQV8ZHZ",
        title="FINAL FANTASY VII REBIRTH Digital Deluxe Edition Upgrade",
        list_price=3.00,
        msrp=20.00,
    )
    assert is_dlc_or_upgrade_product(ff7_upgrade) is True
    assert parse_displaycatalog_product(ff7_upgrade) is None

    # 4. Premium Add-Ons Bundle -> REJECTED
    fh5_addons = make_dc_product(
        product_id="9MZ0SR207MG8",
        title="Forza Horizon 5 Premium Add-Ons Bundle",
        list_price=49.99,
        msrp=49.99,
    )
    assert is_dlc_or_upgrade_product(fh5_addons) is True
    assert parse_displaycatalog_product(fh5_addons) is None

    # 5. Expansion Bundle without IsPrimary base game -> REJECTED
    elden_exp_bundle = make_dc_product(
        product_id="9MXH6KHTJQX8",
        title="ELDEN RING Shadow of the Erdtree Premium Bundle",
        list_price=49.99,
        msrp=49.99,
    )
    elden_exp_bundle["DisplaySkuAvailabilities"][0]["Sku"]["Properties"]["IsBundle"] = True
    elden_exp_bundle["DisplaySkuAvailabilities"][0]["Sku"]["Properties"]["BundledSkus"] = [
        {"BigId": "9NEXP001", "IsPrimary": False},
        {"BigId": "9NART002", "IsPrimary": False},
    ]
    assert is_dlc_or_upgrade_product(elden_exp_bundle) is True
    assert parse_displaycatalog_product(elden_exp_bundle) is None

    # 6. Demo (Properties.IsDemo=True) + GameContent + description 'requires the base game' -> REJECTED
    demo_prod = make_dc_product(
        product_id="9PJD7T6MS6K7",
        title="FINAL FANTASY VII REBIRTH Trial",
        list_price=0.00,
        msrp=0.00,
    )
    demo_prod["Properties"] = {"IsDemo": True}
    assert is_dlc_or_upgrade_product(demo_prod) is True

    req_base = make_dc_product(
        product_id="9NREQBASE001",
        title="Cyberpunk 2077: Phantom Liberty",
        list_price=29.99,
        msrp=29.99,
    )
    req_base["LocalizedProperties"][0]["ShortDescription"] = "Requires the base game Cyberpunk 2077 to play."
    assert is_dlc_or_upgrade_product(req_base) is True

    # 7. _score_xbox_match rejects Upgrade SKU against full game query
    upgrade_data = XboxGameData(
        product_id="9NNS5CDB6CVM",
        title="Starfield Premium Edition Upgrade",
        edition="Premium",
        us_list_price_usd=Decimal("10.49"),
        is_giftable=True,
    )
    assert _score_xbox_match("Starfield Premium Edition", "Premium", upgrade_data) is None


@pytest.mark.asyncio
async def test_soft_quota_never_pauses_listings_and_reactivates_legacy_quota_exhausted(
    db, monkeypatch
):
    """
    Verify:
      1. When Account #1 has sufficient balance ($98.07) and hit 24h soft cap (4/3)
         (even with future cooldown_until) while Account #2 only has $5.00:
         - diagnose_account_coverage returns Account #1 as eligible (failure_reason=None).
         - compute_effective_funding_rate still resolves Account #1's rate (0.72),
           and prefers under-quota funded accounts when one is available.
         - Only prices exceeding $98.07 (e.g. $120.00) fail with 'low_balance'.
      2. BotScheduler.run_quota_reset_and_low_balance_guard NEVER pauses listings for
         'quota_exhausted' and only pauses listings exceeding active balances ($120.00).
      3. check_and_reactivate_paused_listings immediately reactivates legacy listings
         previously paused with LISTING_PAUSE_REASON='quota_exhausted' while Account #1
         still has gifts_sent_24h=4.
    """
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import XboxGameData
    from src.db.models import MSAccountStatus
    from src.modules.market_scanner.scanner_service import (
        check_and_reactivate_paused_listings,
        diagnose_account_coverage,
        listing_pause_reason_key,
        save_listing_pause_reason,
    )
    from src.modules.telegram_bot.scheduler import BotScheduler

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_24H", 3)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_14D", 8)
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 987654321)

    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)

    @asynccontextmanager
    async def session_ctx():
        async with db() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    async with session_ctx() as session:
        acc1 = MSAccount(
            id=1,
            email="richquota@outlook.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="direct://richquota@outlook.com",
            balance_usd=98.07,
            funding_rate=0.72,
            gifts_sent_24h=4,
            gifts_sent_14d=7,
            last_gift_at=now - timedelta(hours=2),
            cooldown_until=now + timedelta(hours=4),
            status=MSAccountStatus.active.value,
        )
        acc2 = MSAccount(
            id=2,
            email="lowbal@outlook.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="direct://lowbal@outlook.com",
            balance_usd=5.00,
            funding_rate=0.85,
            gifts_sent_24h=0,
            gifts_sent_14d=0,
            status=MSAccountStatus.active.value,
        )
        session.add_all([acc1, acc2])
        session.add_all(
            [
                XboxGame(
                    product_id="9NQGAME00001",
                    title="Soft Quota Eligible Game 1",
                    edition="Standard",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=29.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                ),
                XboxGame(
                    product_id="9NQGAME00002",
                    title="Soft Quota Eligible Game 2",
                    edition="Deluxe",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=35.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                ),
                XboxGame(
                    product_id="9NLOWBAL0003",
                    title="Too Expensive Game 3",
                    edition="Standard",
                    us_list_price_usd=120.00,
                    us_sale_price_usd=None,
                    is_on_sale=False,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=810001,
                    xbox_product_id="9NQGAME00001",
                    current_price_usd=39.99,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=810002,
                    xbox_product_id="9NQGAME00002",
                    current_price_usd=44.99,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=810003,
                    xbox_product_id="9NLOWBAL0003",
                    current_price_usd=140.00,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
            ]
        )

    async with session_ctx() as session:
        accs = list((await session.scalars(select(MSAccount).order_by(MSAccount.id.asc()))).all())
        diag_soft = diagnose_account_coverage(accs, Decimal("29.99"), now=now)
        assert diag_soft.eligible_account is not None
        assert diag_soft.eligible_account.id == 1
        assert diag_soft.failure_reason is None
        assert compute_effective_funding_rate(accs, Decimal("29.99"), now=now) == Decimal("0.72")

        # When an under-quota funded account exists alongside acc1, soft preference chooses it
        acc_under = MSAccount(
            id=3,
            email="underquota@outlook.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="direct://underquota@outlook.com",
            balance_usd=50.00,
            funding_rate=0.80,
            gifts_sent_24h=1,
            gifts_sent_14d=2,
            status=MSAccountStatus.active.value,
        )
        diag_pref = diagnose_account_coverage([*accs, acc_under], Decimal("29.99"), now=now)
        assert diag_pref.eligible_account is not None
        assert diag_pref.eligible_account.id == 3
        assert compute_effective_funding_rate([*accs, acc_under], Decimal("29.99"), now=now) == Decimal("0.80")

        diag_low = diagnose_account_coverage(accs, Decimal("120.00"), now=now)
        assert diag_low.eligible_account is None
        assert diag_low.failure_reason == "low_balance"

    sent_texts: list[str] = []
    mock_bot = MagicMock()

    async def _send_msg(chat_id: int, text: str, **_: Any) -> None:
        sent_texts.append(text)

    mock_bot.send_message = AsyncMock(side_effect=_send_msg)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    sched = BotScheduler(
        mock_bot,
        session_factory=session_ctx,
        digiseller_client=mock_digi,
        admin_id=987654321,
    )
    summary = await sched.run_quota_reset_and_low_balance_guard(now=now)
    # 810001 and 810002 MUST NOT be paused for quota_exhausted; only 810003 ($120 > $98.07) pauses!
    assert summary["paused_product_ids"] == [810003]
    assert summary["quota_paused_product_ids"] == []
    assert summary["low_balance_paused_product_ids"] == [810003]
    assert len(sent_texts) == 1
    assert "LOW-BALANCE GUARD" in sent_texts[0]
    assert "GIFT QUOTA GUARD" not in sent_texts[0]

    # Seed legacy quota_exhausted pauses on 810001 & 810002 -> check_and_reactivate_paused_listings
    # MUST reactivate both immediately even while Account #1 still has gifts_sent_24h=4!
    async with session_ctx() as session:
        for pid, xid in ((810001, "9NQGAME00001"), (810002, "9NQGAME00002")):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None
            row.is_active = False
            await save_listing_pause_reason(
                session, pid, reason="quota_exhausted", xbox_product_id=xid, paused_at=now
            )

    live_map = {
        "9NQGAME00001": XboxGameData(
            product_id="9NQGAME00001",
            title="Soft Quota Eligible Game 1",
            edition="Standard",
            us_list_price_usd=Decimal("49.99"),
            us_sale_price_usd=Decimal("29.99"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        ),
        "9NQGAME00002": XboxGameData(
            product_id="9NQGAME00002",
            title="Soft Quota Eligible Game 2",
            edition="Deluxe",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("35.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        ),
        "9NLOWBAL0003": XboxGameData(
            product_id="9NLOWBAL0003",
            title="Too Expensive Game 3",
            edition="Standard",
            us_list_price_usd=Decimal("120.00"),
            us_sale_price_usd=None,
            is_on_sale=False,
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda p: live_map.get(p))
    mock_digi.set_product_active.reset_mock()

    async with session_ctx() as session:
        react_summary = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=5),
            force=True,
        )
    assert react_summary["reactivated_product_ids"] == [810001, 810002]
    assert react_summary["skipped_reasons"].get(810003) == "low_balance"
    mock_digi.set_product_active.assert_any_await(810001, True)
    mock_digi.set_product_active.assert_any_await(810002, True)

    async with session_ctx() as session:
        for pid in (810001, 810002):
            lst = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert lst is not None and lst.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None


@pytest.mark.asyncio
async def test_auto_reactivation_commit_before_telegram_batch_cap_4_and_no_spam(
    db, monkeypatch
):
    """
    Verify serverless-safe zero-spam auto-reactivation:
      1. LAST_REACTIVATION_CHECK is persisted and committed BEFORE external API calls.
      2. Each cron invocation is capped at <= 4 paused listings (with 25s budget guard).
      3. Each reactivated listing is committed immediately BEFORE Telegram notification.
      4. ONE grouped summary message is sent at the end of the batch (never 1 per item).
      5. Cooldown is 2 minutes while remaining_paused > 0, then 10 minutes once drained,
         and already-committed listings are NEVER re-notified on subsequent ticks.
      6. Live already-ON Digiseller products skip set_product_active writes.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import DigisellerProduct, XboxGameData
    from src.db.models import MSAccountStatus
    from src.modules.market_scanner import scanner_service as scanner_mod
    from src.modules.market_scanner.scanner_service import (
        LAST_REACTIVATION_CHECK_KEY,
        check_and_reactivate_paused_listings,
        listing_pause_reason_key,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 987654321)

    now = datetime(2026, 12, 15, 12, 46, 0, tzinfo=timezone.utc)
    pids = [6496506, 6512411, 6512416, 6512428, 6512430, 6512435]

    async with db() as session:
        session.add(
            MSAccount(
                email="batchcap@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://batchcap@outlook.com",
                balance_usd=80.00,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        for idx, pid in enumerate(pids, start=1):
            xid = f"9NBATCHCAP0{idx}"
            session.add(
                XboxGame(
                    product_id=xid,
                    title=f"Batch Game {idx}",
                    edition="Standard",
                    us_list_price_usd=29.99,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                )
            )
            session.add(
                DigisellerListing(
                    digiseller_product_id=pid,
                    xbox_product_id=xid,
                    current_price_usd=18.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                )
            )
            await save_listing_pause_reason(
                session, pid, reason="sale_expired", xbox_product_id=xid, paused_at=now
            )
        await session.commit()

    events: list[str] = []
    live_xbox = {
        f"9NBATCHCAP0{idx}": XboxGameData(
            product_id=f"9NBATCHCAP0{idx}",
            title=f"Batch Game {idx}",
            edition="Standard",
            us_list_price_usd=Decimal("29.99"),
            us_sale_price_usd=Decimal("15.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        )
        for idx in range(1, 7)
    }

    async def fake_fetch_xbox(xid: str) -> XboxGameData | None:
        events.append(f"xbox:{xid}")
        return live_xbox.get(xid)

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=fake_fetch_xbox)

    # First listing (#6496506) is already manually ON on Digiseller -> skips set_product_active write!
    async def fake_bulk_info(req_pids: list[int]) -> dict[int, DigisellerProduct]:
        return {
            6496506: DigisellerProduct(
                product_id=6496506,
                name="Batch Game 1",
                price_usd=Decimal("18.00"),
                category_id=20887,
                is_active=True,
            ),
            6512411: DigisellerProduct(
                product_id=6512411,
                name="Batch Game 2",
                price_usd=Decimal("18.00"),
                category_id=20887,
                is_active=False,
            ),
        }

    mock_digi = MagicMock()
    mock_digi.get_bulk_products_info = AsyncMock(side_effect=fake_bulk_info)
    mock_digi.set_product_active = AsyncMock(
        side_effect=lambda pid, active: events.append(f"digi_enable:{pid}")
    )

    sent_messages: list[str] = []

    async def fake_send_message(chat_id: int, text: str, **_: Any) -> None:
        events.append("telegram_send")
        sent_messages.append(text)

    mock_bot = MagicMock()
    mock_bot.send_message = AsyncMock(side_effect=fake_send_message)

    async with db() as session:
        orig_commit = session.commit

        async def spied_commit() -> None:
            events.append("db_commit")
            await orig_commit()

        monkeypatch.setattr(session, "commit", spied_commit)

        # Batch 1 at 12:46: caps at 4 items
        res1 = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now,
        )

    assert res1["checked_count"] == 4
    assert res1["reactivated_product_ids"] == [6496506, 6512411, 6512416, 6512428]
    assert res1["skipped_write_product_ids"] == [6496506]
    assert res1["remaining_paused"] == 2

    # First commit MUST precede any Xbox HTTP call, and ALL per-listing commits MUST precede Telegram!
    first_xbox_idx = next(i for i, e in enumerate(events) if e.startswith("xbox:"))
    first_commit_idx = events.index("db_commit")
    tg_idx = events.index("telegram_send")
    assert first_commit_idx < first_xbox_idx
    assert all(i < tg_idx for i, e in enumerate(events) if e == "db_commit")
    assert events.count("db_commit") >= 5  # 1 throttle commit + 4 per-listing commits

    # Only ONE grouped summary message sent for Batch 1
    assert len(sent_messages) == 1
    for pid in (6496506, 6512411, 6512416, 6512428):
        assert f"#{pid}" in sent_messages[0]
    for pid in (6512430, 6512435):
        assert f"#{pid}" not in sent_messages[0]

    # set_product_active skipped 6496506 (already ON) and ran for the other 3
    enabled_pids = [call.args[0] for call in mock_digi.set_product_active.await_args_list]
    assert enabled_pids == [6512411, 6512416, 6512428]

    # Verify fresh DB session immediately sees committed state + LAST_REACTIVATION_CHECK
    async with db() as session:
        assert await session.get(SystemSetting, LAST_REACTIVATION_CHECK_KEY) is not None
        for pid in (6496506, 6512411, 6512416, 6512428):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None
        for pid in (6512430, 6512435):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is False

        # Tick at +1m (< 2m remaining_paused drain cooldown) -> rate limited
        res_1m = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=1),
        )
        assert res_1m["skipped_rate_limited"] is True

        # Batch 2 at +2m (12:48): drains remaining 2 items and NEVER re-notifies Batch 1
        res2 = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=2),
        )
        assert res2["checked_count"] == 2
        assert res2["reactivated_product_ids"] == [6512430, 6512435]
        assert res2["remaining_paused"] == 0
        assert len(sent_messages) == 2
        assert "#6512430" in sent_messages[1] and "#6512435" in sent_messages[1]
        for old_pid in (6496506, 6512411, 6512416, 6512428):
            assert f"#{old_pid}" not in sent_messages[1]

        # Tick at +4m (2m after Batch 2, remaining_paused == 0 -> 10m cooldown) -> rate limited!
        res_4m = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=4),
        )
        assert res_4m["skipped_rate_limited"] is True

    # Verify 25s wall-clock safety guard stops cleanly mid-batch without losing committed items
    async with db() as session:
        for pid, xid in ((6512430, "9NBATCHCAP05"), (6512435, "9NBATCHCAP06")):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None
            row.is_active = False
            await save_listing_pause_reason(
                session, pid, reason="sale_expired", xbox_product_id=xid, paused_at=now
            )
        await session.commit()

    mono_ticks = iter([100.0, 130.0])  # hits >25s on item 2
    monkeypatch.setattr(scanner_mod, "_monotonic_now", lambda: next(mono_ticks, 130.0))

    async with db() as session:
        res_budget = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=20),
            force=True,
        )
    assert res_budget["timed_out_budget"] is True
    assert res_budget["reactivated_product_ids"] == [6512430]
    assert res_budget["remaining_paused"] == 1


@pytest.mark.asyncio
async def test_auto_reactivation_impulse_tier_and_stocked_low_balance_guard(
    db, monkeypatch
):
    """
    Verify:
      1. Impulse games (< $20, net profit $1.00 >= $0.80) pass reactivation cleanly.
      2. Mid-ticket ($20-$50 -> >= $1.25), AAA (>= $50 -> >= $2.50), and custom
         LISTING_FLOOR:{pid} override (>= breakeven) are enforced accurately.
      3. Low-Balance Guard strictly skips stocked listings (fulfillment_mode='stocked'
         or stock_count > 0) even with $0.00 MS account balance.
      4. check_and_reactivate_paused_listings automatically reactivates stocked
         listings with stock > 0 and stale 'low_balance' pause flags while keeping
         out-of-stock (qty == 0) stocked listings inactive.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import XboxGameData
    from src.db.models import InventoryLot, MSAccountStatus
    from src.modules.market_scanner.scanner_service import (
        check_and_reactivate_paused_listings,
        listing_floor_key,
        listing_pause_reason_key,
        save_listing_pause_reason,
    )
    from src.modules.telegram_bot.scheduler import BotScheduler

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 987654321)

    now = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        # Active MSAccount with $25.00 balance (0/3 gifts)
        session.add(
            MSAccount(
                email="impulse@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://impulse@outlook.com",
                balance_usd=25.00,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                # 1. Impulse <$20: Xbox $10.00 @ 0.85 = $8.50 cost; sell $10.00 * 0.95 = $9.50 -> profit $1.00 >= $0.80 -> PASS
                XboxGame(
                    product_id="9NIMPULSE01",
                    title="Impulse Hit Game",
                    edition="Standard",
                    us_list_price_usd=19.99,
                    us_sale_price_usd=10.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                ),
                # 2. Impulse <$20 with LISTING_FLOOR override: cost $8.50, sell $9.40 -> net $0.43 >= breakeven ($8.95) -> PASS via custom floor
                XboxGame(
                    product_id="9NIMPFLOOR2",
                    title="Impulse Floor Game",
                    edition="Standard",
                    us_list_price_usd=19.99,
                    us_sale_price_usd=10.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                ),
                # 3. Stocked active listing #6445070 (FC 27 Standard, 5 in stock) -> must NEVER pause for low_balance even if MS bal=0
                XboxGame(
                    product_id="9NFC27STOCK",
                    title="EA SPORTS FC 27 Standard",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=None,
                    is_on_sale=False,
                ),
                # 4. Stocked listing with 0 keys remaining -> stays paused
                XboxGame(
                    product_id="9NEMPTYSTK4",
                    title="Empty Stocked Game",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=None,
                    is_on_sale=False,
                ),
            ]
        )
        await session.flush()

        lot_fc27 = InventoryLot(
            xbox_product_id="9NFC27STOCK",
            digiseller_product_id=6445070,
            supplier_channel="manual_stock",
            quantity_total=5,
            quantity_remaining=5,
            unit_cost_usd=27.65,
            purchased_at=now,
        )
        lot_empty = InventoryLot(
            xbox_product_id="9NEMPTYSTK4",
            digiseller_product_id=6445071,
            supplier_channel="manual_stock",
            quantity_total=5,
            quantity_remaining=0,
            unit_cost_usd=27.65,
            purchased_at=now,
        )
        session.add_all([lot_fc27, lot_empty])
        await session.flush()

        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=920001,
                    xbox_product_id="9NIMPULSE01",
                    current_price_usd=10.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=920002,
                    xbox_product_id="9NIMPFLOOR2",
                    current_price_usd=9.40,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                # Start active to verify Low-Balance Guard does NOT pause stocked #6445070
                DigisellerListing(
                    digiseller_product_id=6445070,
                    xbox_product_id="9NFC27STOCK",
                    current_price_usd=35.00,
                    is_active=True,
                    fulfillment_mode="stocked",
                    cost_basis_usd=27.65,
                    inventory_lot_id=lot_fc27.id,
                ),
                DigisellerListing(
                    digiseller_product_id=6445071,
                    xbox_product_id="9NEMPTYSTK4",
                    current_price_usd=35.00,
                    is_active=False,
                    fulfillment_mode="stocked",
                    cost_basis_usd=27.65,
                    inventory_lot_id=lot_empty.id,
                ),
            ]
        )
        session.add(SystemSetting(key=listing_floor_key(920002), value="9.40"))
        await save_listing_pause_reason(
            session, 920001, reason="sale_expired", xbox_product_id="9NIMPULSE01", paused_at=now
        )
        await save_listing_pause_reason(
            session, 920002, reason="sale_expired", xbox_product_id="9NIMPFLOOR2", paused_at=now
        )
        await save_listing_pause_reason(
            session, 6445071, reason="low_balance", xbox_product_id="9NEMPTYSTK4", paused_at=now
        )
        await session.commit()

    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})
    mock_bot = MagicMock()
    mock_bot.send_message = AsyncMock()

    # Low-Balance Guard MUST skip active stocked #6445070 (Xbox $69.99 > MS $25.00)
    sched = BotScheduler(
        mock_bot,
        session_factory=db,
        digiseller_client=mock_digi,
        admin_id=987654321,
    )
    lb_summary = await sched.run_quota_reset_and_low_balance_guard(now=now)
    assert lb_summary["paused_product_ids"] == []

    # Now simulate #6445070 stuck paused with stale Reason: low_balance in DB
    async with db() as session:
        fc_row = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445070)
        )
        assert fc_row is not None
        fc_row.is_active = False
        await save_listing_pause_reason(
            session, 6445070, reason="low_balance", xbox_product_id="9NFC27STOCK", paused_at=now
        )
        await session.commit()

    live_xbox = {
        "9NIMPULSE01": XboxGameData(
            product_id="9NIMPULSE01",
            title="Impulse Hit Game",
            edition="Standard",
            us_list_price_usd=Decimal("19.99"),
            us_sale_price_usd=Decimal("10.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        ),
        "9NIMPFLOOR2": XboxGameData(
            product_id="9NIMPFLOOR2",
            title="Impulse Floor Game",
            edition="Standard",
            us_list_price_usd=Decimal("19.99"),
            us_sale_price_usd=Decimal("10.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda xid: live_xbox.get(xid))

    async with db() as session:
        react_res = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now + timedelta(minutes=1),
        )

    assert react_res["reactivated_product_ids"] == [920001, 920002, 6445070]
    assert react_res["skipped_reasons"].get(6445071) == "stocked_out_of_stock"

    from types import SimpleNamespace
    from src.modules.market_scanner.scanner_service import (
        diagnose_account_coverage,
        should_skip_low_balance_guard,
    )

    assert should_skip_low_balance_guard(SimpleNamespace(fulfillment_mode="stocked", stock_count=0)) is True
    assert should_skip_low_balance_guard(SimpleNamespace(fulfillment_mode="on_demand", stock_count=5)) is True
    assert should_skip_low_balance_guard(SimpleNamespace(fulfillment_mode="on_demand", stock_count=0)) is False
    diag_stocked = diagnose_account_coverage(
        [], Decimal("69.99"), listing=SimpleNamespace(fulfillment_mode="on_demand", stock_count=5)
    )
    assert diag_stocked.skipped_stocked is True
    assert diag_stocked.failure_reason is None

    async with db() as session:
        for pid in (920001, 920002, 6445070):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None
        empty_row = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445071)
        )
        assert empty_row is not None and empty_row.is_active is False


@pytest.mark.asyncio
async def test_cleanup_sleeping_listings_retires_dead_skips_protected_and_blocks_reactivation(
    db, monkeypatch
):
    """
    Regression tests for Task 4:
      1. cleanup_sleeping_listings() strictly skips:
         - AUTO_SYNC_IGNORED:* partner listings
         - stocked listings (fulfillment_mode='stocked' or stock > 0)
         - young listings (< DEAD_LISTING_MIN_AGE_DAYS = 7 days)
         - listings with sales > 0 (DB Order or live Digiseller sales)
         - listings with views >= DEAD_LISTING_MAX_VIEWS (10)
      2. Retires sleeping on_demand listings with 0 sales & < 10 views (and falls back
         to 0 sales + age >= 7d + competitor undercut below breakeven when live Digiseller
         API returns views=None), disabling on Digiseller, setting listing.is_active=False,
         setting LISTING_PAUSE_REASON:{pid} = 'retired_dead', and logging to OPS_ACTIVITY_LOG.
      3. 'retired_dead' listings are permanently excluded from BOTH
         check_and_reactivate_paused_listings() AND /unpause_all (cmd_unpause_all).
      4. Verifies 1-day rate limit on run_daily_sleeping_listings_cleanup_if_due() and
         --cleanup-sleeping CLI flag parsing in scripts/fix_categories.py.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock
    from scripts.fix_categories import _parse_args as parse_fix_cat_args
    from src.core.ops_log import load_ops_activity_log
    from src.core.schemas import CompetitorListing, XboxGameData
    from src.db.models import InventoryLot, MSAccountStatus, Order, OrderStatus
    from src.modules.market_scanner import scanner_service as scanner_mod
    from src.modules.market_scanner.scanner_service import (
        RETIRED_DEAD_REASON,
        check_and_reactivate_paused_listings,
        cleanup_sleeping_listings,
        listing_pause_reason_key,
        parse_listing_pause_reason,
        run_daily_sleeping_listings_cleanup_if_due,
    )
    from src.modules.telegram_bot.handlers import cmd_unpause_all

    cli_args = parse_fix_cat_args(["--cleanup-sleeping", "--apply"])
    assert cli_args.cleanup_sleeping is True
    assert cli_args.apply is True

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", True)
    monkeypatch.setattr(settings, "DEAD_LISTING_MIN_AGE_DAYS", 7)
    monkeypatch.setattr(settings, "DEAD_LISTING_MAX_VIEWS", 10)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    async def fast_sleep(_d: float) -> None:
        return None

    monkeypatch.setattr(scanner_mod.asyncio, "sleep", fast_sleep)

    now = datetime(2026, 12, 16, 18, 0, 0, tzinfo=timezone.utc)
    old_created = now - timedelta(days=14)
    young_created = now - timedelta(days=3)

    async with db() as session:
        session.add(
            MSAccount(
                email="deadclean@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://deadclean@outlook.com",
                balance_usd=200.00,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        specs = [
            ("9NPARTNER001", 950001, "Partner Ignored Game", "on_demand", old_created),
            ("9NSTOCKED002", 950002, "Stocked Protected Game", "stocked", old_created),
            ("9NYOUNG00003", 950003, "Young 3d Game", "on_demand", young_created),
            ("9NHASSALES04", 950004, "Has Sales Game", "on_demand", old_created),
            ("9NHIGHVIEW05", 950005, "High Views 25 Game", "on_demand", old_created),
            ("9NSLEEPING06", 950006, "Sleeping 0 Sales 4 Views", "on_demand", old_created),
            ("9NFALLBACK07", 950007, "No Views Undercut Fallback", "on_demand", old_created),
        ]
        for xid, pid, title, mode, c_at in specs:
            session.add(
                XboxGame(
                    product_id=xid,
                    title=title,
                    edition="Standard",
                    us_list_price_usd=39.99,
                    us_sale_price_usd=20.00,  # breakeven = (20 * 0.85) / 0.95 = $17.90
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                )
            )
            await session.flush()
            lot_id = None
            if mode == "stocked":
                lot = InventoryLot(
                    xbox_product_id=xid,
                    digiseller_product_id=pid,
                    supplier_channel="manual_stock",
                    quantity_total=2,
                    quantity_remaining=2,
                    unit_cost_usd=15.00,
                    purchased_at=old_created,
                )
                session.add(lot)
                await session.flush()
                lot_id = lot.id
            session.add(
                DigisellerListing(
                    digiseller_product_id=pid,
                    xbox_product_id=xid,
                    current_price_usd=24.99,
                    is_active=True,
                    fulfillment_mode=mode,
                    inventory_lot_id=lot_id,
                    created_at=c_at,
                )
            )
        session.add(SystemSetting(key="AUTO_SYNC_IGNORED:950001", value="1"))
        session.add(
            Order(
                invoice_id="INV-HAS-SALE-4",
                unique_code="CAFEBABE00000004",
                digiseller_product_id=950004,
                xbox_product_id="9NHASSALES04",
                sell_price_usd=24.99,
                status=OrderStatus.delivered.value,
            )
        )
        await session.commit()

    product_data_by_pid = {
        950005: {"product": {"id": 950005, "statistics": {"sales": 0, "views": 25}}},
        950006: {"product": {"id": 950006, "statistics": {"sales": 0, "views": 4}}},
        # Live Digiseller API shape: no views field in statistics!
        950007: {"product": {"id": 950007, "statistics": {"sales": 0, "sales_hidden": 0}}},
    }
    mock_digi = MagicMock()
    mock_digi.SUPPORTS_REMOTE_PRODUCT_DELETE = False
    mock_digi.get_product_data = AsyncMock(side_effect=lambda pid: product_data_by_pid.get(int(pid)))
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    mock_analyzer = MagicMock()
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=888777,
                title="No Views Undercut Fallback Xbox Key",
                price_usd=Decimal("12.50"),  # < $17.90 breakeven!
                sales_count=40,
                seller_id=99911,
                seller_name="CheapRival",
            )
        ]
    )

    # 1. dry_run_only=True flags 950006 & 950007 with zero remote writes or DB mutations
    async with db() as session:
        dry_res = await cleanup_sleeping_listings(
            session,
            mock_digi,
            dry_run_only=True,
            now=now,
            plati_analyzer=mock_analyzer,
        )
    assert dry_res["flagged_product_ids"] == [950006, 950007]
    assert dry_res["retired_product_ids"] == []
    assert dry_res["skipped_reasons"][950001] == "partner_ignored"
    assert dry_res["skipped_reasons"][950002] == "stocked_listing"
    assert dry_res["skipped_reasons"][950003] == "under_min_age_7d"
    assert dry_res["skipped_reasons"][950004] == "has_sales"
    assert "views_above_max" in dry_res["skipped_reasons"][950005]
    mock_digi.set_product_active.assert_not_awaited()

    # 2. Live daily hook retires 950006 & 950007 as 'retired_dead', logs to OPS_ACTIVITY_LOG,
    #    and rate-limits repeat calls within 24 hours
    live_res = await run_daily_sleeping_listings_cleanup_if_due(
        db,
        mock_digi,
        plati_analyzer=mock_analyzer,
        now=now,
    )
    assert live_res["skipped_rate_limited"] is False
    assert live_res["retired_product_ids"] == [950006, 950007]
    mock_digi.set_product_active.assert_any_await(950006, False)
    mock_digi.set_product_active.assert_any_await(950007, False)
    assert mock_digi.set_product_active.await_count == 2

    rate_lim = await run_daily_sleeping_listings_cleanup_if_due(
        db,
        mock_digi,
        plati_analyzer=mock_analyzer,
        now=now + timedelta(hours=6),
    )
    assert rate_lim["skipped_rate_limited"] is True

    async with db() as session:
        for pid in (950006, 950007):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is False
            pr = await session.get(SystemSetting, listing_pause_reason_key(pid))
            meta = parse_listing_pause_reason(pr.value if pr else None)
            assert meta is not None and meta["reason"] == RETIRED_DEAD_REASON

        ops = await load_ops_activity_log(session)
        assert any(e["category"] == "dead_cleanup" and "950006" in e["message"] for e in ops)

    # 3. Even if Xbox drops cost to $5.00 (super profitable!), neither auto-reactivation
    #    nor /unpause_all may EVER re-enable 'retired_dead' listings!
    mock_digi.set_product_active.reset_mock()
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        side_effect=lambda xid: XboxGameData(
            product_id=xid,
            title="Cheap Renewed Sale",
            edition="Standard",
            us_list_price_usd=Decimal("39.99"),
            us_sale_price_usd=Decimal("5.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=10),
            is_giftable=True,
        )
    )

    async with db() as session:
        react_res = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            now=now + timedelta(hours=1),
            force=True,
        )
    assert react_res["reactivated_product_ids"] == []
    assert react_res["skipped_reasons"][950006] == "ineligible_reason:retired_dead"
    assert react_res["skipped_reasons"][950007] == "ineligible_reason:retired_dead"
    mock_digi.set_product_active.assert_not_awaited()

    unpause_replies: list[str] = []
    msg = SimpleNamespace(
        chat=SimpleNamespace(id=987654321),
        bot=None,
        answer=AsyncMock(side_effect=lambda text, **_: unpause_replies.append(text)),
    )
    await cmd_unpause_all(
        msg,  # type: ignore[arg-type]
        session_factory=db,
        digiseller_client=mock_digi,
        xbox_catalog=mock_xbox,
    )
    assert any("Reactivated: 0" in r for r in unpause_replies)
    mock_digi.set_product_active.assert_not_awaited()


@pytest.mark.asyncio
async def test_expiry_guard_live_recheck_skips_pause_when_xbox_extended_or_active(
    db, monkeypatch: pytest.MonkeyPatch
):
    """
    Upgrade 1: Before emitting sale_expiring_soon or sale_expired, expiry guard MUST
    re-fetch live Xbox US metadata and update XboxGame in DB first. If Xbox already
    extended sale_end_at beyond 45 minutes or kept the discounted price with no expiry,
    DO NOT pause the listing; pause only when live Xbox confirms expiry <= 45m.
    """
    monkeypatch.setattr(settings, "SALE_EXPIRY_SHUTOFF_MINUTES", 45)
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import XboxGameData
    from src.modules.market_scanner.scanner_service import check_expiry_and_profit_guard

    now = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        session.add(
            MSAccount(
                email="extended_check@live.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://proxy:1080",
                balance_usd=80.0,
                funding_rate=0.70,
                gifts_sent_24h=0,
                gifts_sent_14d=0,
                status="active",
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NFC27STD070",
                    title="FC 27 Standard",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(minutes=20),  # stale DB says <= 45m!
                ),
                XboxGame(
                    product_id="9NKEEPDISC71",
                    title="Continued Discount Game",
                    edition="Standard",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=19.99,
                    is_on_sale=True,
                    sale_end_at=now - timedelta(minutes=10),  # stale DB thought expired!
                ),
                XboxGame(
                    product_id="9NREALEXP072",
                    title="Truly Expiring Soon",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=24.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(minutes=25),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6445070,
                    xbox_product_id="9NFC27STD070",
                    current_price_usd=21.90,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445071,
                    xbox_product_id="9NKEEPDISC71",
                    current_price_usd=17.50,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445072,
                    xbox_product_id="9NREALEXP072",
                    current_price_usd=21.00,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await session.commit()

    extended_end = now + timedelta(days=3)
    live_xbox = {
        "9NFC27STD070": XboxGameData(
            product_id="9NFC27STD070",
            title="FC 27 Standard",
            edition="Standard",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("27.99"),
            is_on_sale=True,
            sale_end_at=extended_end,
            is_giftable=True,
        ),
        "9NKEEPDISC71": XboxGameData(
            product_id="9NKEEPDISC71",
            title="Continued Discount Game",
            edition="Standard",
            us_list_price_usd=Decimal("49.99"),
            us_sale_price_usd=Decimal("19.99"),
            is_on_sale=True,
            sale_end_at=None,  # active discount without imminent expiry
            is_giftable=True,
        ),
        "9NREALEXP072": XboxGameData(
            product_id="9NREALEXP072",
            title="Truly Expiring Soon",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("24.99"),
            is_on_sale=True,
            sale_end_at=now + timedelta(minutes=25),
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        side_effect=lambda pid: live_xbox.get(pid)
    )

    stats: dict[str, int] = {}
    async with db() as session:
        alerts = await check_expiry_and_profit_guard(
            session,
            now=now,
            check_profit_floor=False,
            xbox_client=mock_xbox,
            stats_out=stats,
        )
        await session.commit()

        g_fc = await session.get(XboxGame, "9NFC27STD070")
        g_keep = await session.get(XboxGame, "9NKEEPDISC71")
        assert g_fc is not None
        assert g_fc.sale_end_at.replace(tzinfo=timezone.utc) == extended_end
        assert g_keep is not None
        assert g_keep.sale_end_at is None

    assert [a.digiseller_product_id for a in alerts] == [6445072]
    assert alerts[0].reason == "sale_expiring_soon"
    assert stats["live_xbox_rechecked"] == 3
    assert stats["extended_kept_active"] == 2
    assert mock_xbox.fetch_product_metadata_relaxed.await_count == 3


@pytest.mark.asyncio
async def test_expiry_guard_sale_expired_auto_bumps_safe_floor_or_pauses_uncovered(
    db, monkeypatch: pytest.MonkeyPatch
):
    """
    Upgrade 1: When a sale truly expires (regular_list_price takes over):
    - If an active MS account covers the regular price AND raising to safe_floor is
      profitable, raise price on Digiseller & keep listing active (no pause alert).
    - If the regular price exceeds all active MS account balances, pause it.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.ops_log import load_ops_activity_log
    from src.core.schemas import XboxGameData
    from src.modules.market_scanner.scanner_service import (
        check_expiry_and_profit_guard,
        compute_safe_floor_price,
    )

    monkeypatch.setattr(settings, "SALE_EXPIRY_SHUTOFF_MINUTES", 45)
    monkeypatch.setattr(settings, "DRY_RUN", False)
    now = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        session.add(
            MSAccount(
                email="expiry_bump@live.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://proxy:1080",
                balance_usd=50.0,
                funding_rate=0.70,
                gifts_sent_24h=0,
                gifts_sent_14d=0,
                status="active",
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NBUMPABLE00",
                    title="Bumpable Regular Price Game",
                    edition="Standard",
                    us_list_price_usd=39.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                    sale_end_at=now - timedelta(minutes=5),
                ),
                XboxGame(
                    product_id="9NTOOEXP0101",
                    title="Uncovered Regular Price Game",
                    edition="Standard",
                    us_list_price_usd=69.99,  # > $50.00 MS balance
                    us_sale_price_usd=25.00,
                    is_on_sale=True,
                    sale_end_at=now - timedelta(minutes=5),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6445100,
                    xbox_product_id="9NBUMPABLE00",
                    current_price_usd=21.90,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445101,
                    xbox_product_id="9NTOOEXP0101",
                    current_price_usd=22.50,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await session.commit()

    live_xbox = {
        "9NBUMPABLE00": XboxGameData(
            product_id="9NBUMPABLE00",
            title="Bumpable Regular Price Game",
            edition="Standard",
            us_list_price_usd=Decimal("39.99"),
            us_sale_price_usd=Decimal("39.99"),
            is_on_sale=False,
            sale_end_at=None,
            is_giftable=True,
        ),
        "9NTOOEXP0101": XboxGameData(
            product_id="9NTOOEXP0101",
            title="Uncovered Regular Price Game",
            edition="Standard",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("69.99"),
            is_on_sale=False,
            sale_end_at=None,
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        side_effect=lambda pid: live_xbox.get(pid)
    )
    mock_digi = MagicMock()
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})

    _, _, expected_safe_floor = compute_safe_floor_price(
        Decimal("39.99"),
        Decimal("0.70"),
        settings.total_fee_decimal,
        reference_price_usd=Decimal("21.90"),
    )

    stats: dict[str, int] = {}
    async with db() as session:
        alerts = await check_expiry_and_profit_guard(
            session,
            now=now,
            check_profit_floor=False,
            xbox_client=mock_xbox,
            digiseller_client=mock_digi,
            stats_out=stats,
        )
        await session.commit()

        from sqlalchemy import select as sa_select

        l_bumped = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445100)
        )
        assert l_bumped is not None
        assert Decimal(str(l_bumped.current_price_usd)) == expected_safe_floor
        assert l_bumped.is_active is True

        ops_entries = await load_ops_activity_log(session)
        assert any(
            e.get("category") == "expiry_guard" and "6445100" in str(e.get("message", ""))
            for e in ops_entries
        )

    mock_digi.update_prices_bulk.assert_awaited_once_with({6445100: expected_safe_floor})
    assert [a.digiseller_product_id for a in alerts] == [6445101]
    assert alerts[0].reason == "sale_expired"
    assert stats["price_bumped_count"] == 1


@pytest.mark.asyncio
async def test_reactivation_rescues_impulse_bracket_and_auto_bumps_underfloor(
    db, monkeypatch: pytest.MonkeyPatch
):
    """
    Upgrade 2: Smart Auto-Reactivation + Auto-Price-Rescue:
    - #6445070 (FC 27 Standard, cost $27.99 * 0.70 = $19.593, sell $21.90 -> +$1.21)
      passes the lowered <$35 ($0.75) bracket and reactivates WITHOUT needing a bump.
    - #6445075 (paused with negative_margin, cost $30.00 * 0.70 = $21.00, old sell $21.50
      -> -$0.58) is rescued automatically via update_prices_bulk + set_product_active(True),
      with the bump logged to OPS_ACTIVITY_LOG.
    - #6445076 (under-floor, REPRICE_PAUSED=true) respects the repricer lock and stays paused.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.ops_log import load_ops_activity_log
    from src.core.schemas import XboxGameData
    from src.db.models import SystemSetting
    from src.modules.market_scanner.scanner_service import (
        check_and_reactivate_paused_listings,
        compute_safe_floor_price,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)
    now = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        session.add(
            MSAccount(
                email="rescue_acc@live.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://proxy:1080",
                balance_usd=100.0,
                funding_rate=0.70,
                gifts_sent_24h=0,
                gifts_sent_14d=0,
                status="active",
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NFC27STD070",
                    title="FC 27 Standard",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=5),
                ),
                XboxGame(
                    product_id="9NRESCUEBUMP",
                    title="Auto Price Rescue Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=30.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=4),
                ),
                XboxGame(
                    product_id="9NREPRICEBLK",
                    title="Reprice Paused Locked Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=30.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=4),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6445070,
                    xbox_product_id="9NFC27STD070",
                    current_price_usd=21.90,  # +$1.21 net profit -> passes >= $0.75 (<$35)
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445075,
                    xbox_product_id="9NRESCUEBUMP",
                    current_price_usd=21.50,  # -$0.58 -> auto-bumped to rescue_price
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445076,
                    xbox_product_id="9NREPRICEBLK",
                    current_price_usd=21.50,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 6445070, reason="sale_expiring_soon", xbox_product_id="9NFC27STD070", paused_at=now - timedelta(hours=1)
        )
        await save_listing_pause_reason(
            session, 6445075, reason="negative_margin", xbox_product_id="9NRESCUEBUMP", paused_at=now - timedelta(hours=1)
        )
        await save_listing_pause_reason(
            session, 6445076, reason="sale_expired", xbox_product_id="9NREPRICEBLK", paused_at=now - timedelta(hours=1)
        )
        session.add(SystemSetting(key="REPRICE_PAUSED:6445076", value="true"))
        await session.commit()

    live_xbox = {
        "9NFC27STD070": XboxGameData(
            product_id="9NFC27STD070",
            title="FC 27 Standard",
            edition="Standard",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("27.99"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=5),
            is_giftable=True,
        ),
        "9NRESCUEBUMP": XboxGameData(
            product_id="9NRESCUEBUMP",
            title="Auto Price Rescue Game",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("30.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=4),
            is_giftable=True,
        ),
        "9NREPRICEBLK": XboxGameData(
            product_id="9NREPRICEBLK",
            title="Reprice Paused Locked Game",
            edition="Standard",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("30.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=4),
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        side_effect=lambda pid: live_xbox.get(pid)
    )
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    mock_digi.get_bulk_products_info = AsyncMock(return_value={})
    mock_digi.list_seller_products = None
    mock_bot = MagicMock()
    mock_bot.send_message = AsyncMock()

    _, _, expected_rescue = compute_safe_floor_price(
        Decimal("30.00"),
        Decimal("0.70"),
        settings.total_fee_decimal,
        reference_price_usd=Decimal("21.50"),
    )

    async with db() as session:
        summary = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=mock_bot,
            now=now,
            force=True,
        )
        await session.commit()

        from sqlalchemy import select as sa_select

        l_fc = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445070)
        )
        l_res = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445075)
        )
        l_blk = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445076)
        )
        assert l_fc is not None and l_fc.is_active is True
        assert Decimal(str(l_fc.current_price_usd)) == Decimal("21.90")
        assert l_res is not None and l_res.is_active is True
        assert Decimal(str(l_res.current_price_usd)) == expected_rescue
        assert l_blk is not None and l_blk.is_active is False

        ops_entries = await load_ops_activity_log(session)
        assert any(
            e.get("category") == "reactivation"
            and 6445075 in (e.get("details") or {}).get("price_rescued_product_ids", [])
            for e in ops_entries
        )

    assert summary["reactivated_product_ids"] == [6445070, 6445075]
    assert summary["price_rescued_product_ids"] == [6445075]
    assert "profit_below_min" in summary["skipped_reasons"][6445076]
    mock_digi.update_prices_bulk.assert_awaited_once_with({6445075: expected_rescue})
    mock_digi.set_product_active.assert_any_await(6445070, True)
    mock_digi.set_product_active.assert_any_await(6445075, True)
    assert mock_digi.set_product_active.await_count == 2


@pytest.mark.asyncio
async def test_reactivation_syncs_manual_digiseller_reenables_to_db(
    db, monkeypatch: pytest.MonkeyPatch
):
    """
    Upgrade 3: When a DB-paused listing (excluding 'retired_dead') is ALREADY ON in
    Digiseller (manual owner reactivation) and passes breakeven + balance safety:
    - Sync listing.is_active = True and clear LISTING_PAUSE_REASON:{pid} in Supabase.
    - Do NOT redundantly call set_product_active.
    - Keep 'retired_dead' and unsafe (below breakeven) manual-ON listings out of sync.
    """
    from unittest.mock import AsyncMock, MagicMock
    from src.core.schemas import XboxGameData
    from src.db.models import SystemSetting
    from src.modules.market_scanner.scanner_service import (
        check_and_reactivate_paused_listings,
        listing_pause_reason_key,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", True)
    now = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)

    async with db() as session:
        session.add(
            MSAccount(
                email="manual_sync@live.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://proxy:1080",
                balance_usd=60.0,
                funding_rate=0.70,
                gifts_sent_24h=0,
                gifts_sent_14d=0,
                status="active",
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NMANSYNC080",
                    title="Manual Re-Enabled With Reason",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=3),
                ),
                XboxGame(
                    product_id="9NMANNOPRS81",
                    title="Manual Re-Enabled No Reason",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=3),
                ),
                XboxGame(
                    product_id="9NMANRETIR82",
                    title="Retired Dead Game",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=3),
                ),
                XboxGame(
                    product_id="9NMANUNSAF83",
                    title="Manual ON Below Breakeven",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=27.99,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=3),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6445080,
                    xbox_product_id="9NMANSYNC080",
                    current_price_usd=22.00,  # safe breakeven
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445081,
                    xbox_product_id="9NMANNOPRS81",
                    current_price_usd=22.00,  # safe breakeven, manual pause (no reason)
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445082,
                    xbox_product_id="9NMANRETIR82",
                    current_price_usd=25.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445083,
                    xbox_product_id="9NMANUNSAF83",
                    current_price_usd=18.00,  # below breakeven -$2.49
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 6445080, reason="sale_expiring_soon", xbox_product_id="9NMANSYNC080", paused_at=now - timedelta(hours=1)
        )
        await save_listing_pause_reason(
            session, 6445082, reason="retired_dead", xbox_product_id="9NMANRETIR82", paused_at=now - timedelta(days=5)
        )
        await save_listing_pause_reason(
            session, 6445083, reason="negative_margin", xbox_product_id="9NMANUNSAF83", paused_at=now - timedelta(hours=1)
        )
        await session.commit()

    live_xbox_item = XboxGameData(
        product_id="9NMANSYNC080",
        title="Manual Re-Enabled",
        edition="Standard",
        us_list_price_usd=Decimal("69.99"),
        us_sale_price_usd=Decimal("27.99"),
        is_on_sale=True,
        sale_end_at=now + timedelta(days=3),
        is_giftable=True,
    )
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(return_value=live_xbox_item)

    mock_digi = MagicMock()
    mock_digi.get_bulk_products_info = AsyncMock(
        return_value={
            6445080: {"is_active": True, "price": 22.00},
            6445081: {"is_active": True, "price": 22.00},
            6445082: {"is_active": True, "price": 25.00},
            6445083: {"is_active": True, "price": 18.00},
        }
    )
    mock_digi.list_seller_products = None
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})
    mock_digi.update_prices_bulk = None

    async with db() as session:
        summary = await check_and_reactivate_paused_listings(
            session,
            digiseller_client=mock_digi,
            xbox_client=mock_xbox,
            bot=None,
            now=now,
            force=True,
        )
        await session.commit()

        from sqlalchemy import select as sa_select

        l0 = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445080)
        )
        l1 = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445081)
        )
        l2 = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445082)
        )
        l3 = await session.scalar(
            sa_select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445083)
        )
        assert l0 is not None and l0.is_active is True
        assert await session.get(SystemSetting, listing_pause_reason_key(6445080)) is None
        assert l1 is not None and l1.is_active is True
        assert l2 is not None and l2.is_active is False
        assert l3 is not None and l3.is_active is False

    assert sorted(summary["synced_live_product_ids"]) == [6445080, 6445081]
    assert sorted(summary["reactivated_product_ids"]) == [6445080, 6445081]
    assert sorted(summary["skipped_write_product_ids"]) == [6445080, 6445081]
    mock_digi.set_product_active.assert_not_awaited()

