"""
tests/test_listing_generator.py
===============================
Offline unit tests for src/modules/digiseller_client/listing_generator.py.
Uses httpx.MockTransport and in-memory Pillow images — no live network calls.
"""

from __future__ import annotations

import json
import re
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from urllib.parse import urlparse

import httpx
import pytest
from PIL import Image

from src.core.schemas import XboxGameData
from src.modules.digiseller_client.listing_generator import (
    COVER_BADGES,
    OFFICIAL_XBOX_REDEEM_URL,
    ListingCopy,
    generate_cover_image,
    generate_listing_copy,
)


def _sample_game(
    *,
    title: str = "Elden Ring",
    edition: str | None = "Deluxe",
    cover_image_url: str | None = "https://cdn.example.com/elden.jpg",
) -> XboxGameData:
    return XboxGameData(
        product_id="9N35J89412AB",
        title=title,
        edition=edition,
        us_list_price_usd=Decimal("79.99"),
        us_sale_price_usd=Decimal("47.99"),
        is_on_sale=True,
        cover_image_url=cover_image_url,
        is_giftable=True,
    )


def _make_solid_image_bytes(
    color: tuple[int, int, int],
    *,
    size: tuple[int, int] = (1200, 600),
    fmt: str = "JPEG",
) -> bytes:
    buf = BytesIO()
    Image.new("RGB", size, color).save(buf, format=fmt)
    return buf.getvalue()


# ============================================================
#  1. generate_listing_copy — Deterministic Template Tests
# ============================================================


class TestGenerateListingCopyTemplates:
    @pytest.mark.asyncio
    async def test_default_template_copy_no_llm_call(self, monkeypatch, tmp_path: Path):
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        empty_env = tmp_path / ".env"
        empty_env.write_text("# No LLM key configured\nDRY_RUN=true\n", encoding="utf-8")

        def fail_if_called(request: httpx.Request) -> httpx.Response:
            raise AssertionError("No HTTP request should be sent when LLM_API_KEY is unset")

        game = _sample_game(title="Alan Wake 2", edition="Deluxe")
        portal_url = "https://portal.example.com/redeem"

        async with httpx.AsyncClient(transport=httpx.MockTransport(fail_if_called)) as http:
            copy = await generate_listing_copy(
                game,
                portal_url,
                httpx_client=http,
                env_file=empty_env,
            )

        assert isinstance(copy, ListingCopy)
        assert copy.used_llm is False

        # Titles: bilingual SEO keywords + game + edition
        assert "Alan Wake 2" in copy.title_en
        assert "Deluxe Edition" in copy.title_en
        assert "25-Digit Key" in copy.title_en
        assert "US" in copy.title_en
        assert "Instant" in copy.title_en

        assert "Alan Wake 2" in copy.title_ru
        assert "Deluxe Edition" in copy.title_ru
        assert "25" in copy.title_ru
        assert "US" in copy.title_ru
        assert "Xbox" in copy.title_ru

        # EN description requirements (Plati trust standard: zero external portal links)
        en_low = copy.description_en.lower()
        assert portal_url not in copy.description_en
        assert ".vercel.app" not in en_low
        assert "portal.example.com" not in en_low
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_en
        assert re.findall(r"https?://[^\s<>\"')\]}]+", copy.description_en) == [
            OFFICIAL_XBOX_REDEEM_URL
        ]
        assert "25-digit" in en_low
        assert "united states (us)" in en_low
        assert "us vpn" in en_low
        assert "+$2" in copy.description_en
        assert "video" in en_low
        assert "non-refundable" in en_low

        # RU description requirements (zero external portal links, official MS link only)
        ru_low = copy.description_ru.lower()
        assert portal_url not in copy.description_ru
        assert ".vercel.app" not in ru_low
        assert "portal.example.com" not in ru_low
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_ru
        assert re.findall(r"https?://[^\s<>\"')\]}]+", copy.description_ru) == [
            OFFICIAL_XBOX_REDEEM_URL
        ]
        assert "25 символов" in ru_low or "25-значн" in ru_low
        assert "us vpn" in ru_low
        assert "рф" in ru_low
        assert "+$2" in copy.description_ru
        assert "видеозапис" in ru_low

    @pytest.mark.asyncio
    async def test_does_not_duplicate_edition_already_in_title(self, monkeypatch, tmp_path: Path):
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        empty_env = tmp_path / ".env"
        empty_env.write_text("", encoding="utf-8")

        game = _sample_game(title="Cyberpunk 2077: Ultimate Edition", edition="Ultimate")
        copy = await generate_listing_copy(
            game,
            "https://portal.example.com/redeem",
            env_file=empty_env,
        )

        assert copy.title_en.count("Ultimate") == 1
        assert copy.title_ru.count("Ultimate") == 1

    @pytest.mark.asyncio
    async def test_handles_none_edition_and_allows_empty_portal_url(
        self, monkeypatch, tmp_path: Path
    ):
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        empty_env = tmp_path / ".env"
        empty_env.write_text("", encoding="utf-8")

        game = _sample_game(title="Hollow Knight", edition=None)
        copy = await generate_listing_copy(
            game,
            "https://my-shop.vercel.app/redeem",
            env_file=empty_env,
        )
        assert "None" not in copy.title_en
        assert "None" not in copy.title_ru
        assert ".vercel.app" not in copy.description_en
        assert ".vercel.app" not in copy.description_ru

        copy_empty = await generate_listing_copy(game, "   ", env_file=empty_env)
        assert OFFICIAL_XBOX_REDEEM_URL in copy_empty.description_en
        assert OFFICIAL_XBOX_REDEEM_URL in copy_empty.description_ru


# ============================================================
#  2. generate_listing_copy — Optional LLM & Safe Fallback
# ============================================================


class TestGenerateListingCopyLLM:
    @pytest.mark.asyncio
    async def test_uses_openai_compatible_endpoint_from_dotenv(self, monkeypatch, tmp_path: Path):
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        monkeypatch.delenv("LLM_BASE_URL", raising=False)
        monkeypatch.delenv("LLM_MODEL", raising=False)

        dotenv_path = tmp_path / ".env"
        dotenv_path.write_text(
            "\n".join(
                [
                    'LLM_API_KEY="sk-test-openai-key"',
                    "LLM_BASE_URL=https://llm.mock.local/v1",
                    "LLM_MODEL=gpt-4o-mini-test",
                ]
            ),
            encoding="utf-8",
        )

        seen_requests: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            assert request.method == "POST"
            assert str(request.url) == "https://llm.mock.local/v1/chat/completions"
            assert request.headers.get("Authorization") == "Bearer sk-test-openai-key"
            body = json.loads(request.content.decode("utf-8"))
            seen_requests.append(body)

            llm_json = {
                "title_ru": "Forza Horizon 5 — Ключ 25 символов Xbox Series X|S (US) Автовыдача",
                "title_en": "Forza Horizon 5 — 25-Digit Xbox Series X|S Key (US) Instant",
                "description_ru": (
                    "25-значный цифровой ключ Xbox US. "
                    "См. https://leak.vercel.app/redeem или https://www.xbox.com/en-us/redeem. "
                    "Нужен US VPN только при активации. Без входа в аккаунт."
                ),
                "description_en": (
                    "25-digit Xbox US key via https://portal.example.com/redeem. "
                    "US VPN required for activation only. No account login needed."
                ),
            }
            # Wrap in markdown fences to test defensive fence stripping
            wrapped = f"```json\n{json.dumps(llm_json, ensure_ascii=False)}\n```"
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": wrapped}}]},
            )

        game = _sample_game(title="Forza Horizon 5", edition=None)
        portal_url = "https://plati-xbox-automation.vercel.app/redeem"

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            copy = await generate_listing_copy(
                game,
                portal_url,
                httpx_client=http,
                env_file=dotenv_path,
            )

        assert len(seen_requests) == 1
        assert seen_requests[0]["model"] == "gpt-4o-mini-test"
        sys_msg = seen_requests[0]["messages"][0]["content"]
        assert OFFICIAL_XBOX_REDEEM_URL in sys_msg
        assert "FORBIDDEN" in sys_msg
        assert ".vercel.app" in sys_msg
        assert copy.used_llm is True
        assert copy.title_en.startswith("Forza Horizon 5")
        # External/portal/.vercel.app URLs MUST be stripped; ONLY official Microsoft URL allowed
        assert ".vercel.app" not in copy.description_ru
        assert ".vercel.app" not in copy.description_en
        assert "portal.example.com" not in copy.description_en
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_ru
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_en

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "mode",
        ["http_500", "connect_error", "invalid_json", "missing_field"],
    )
    async def test_llm_errors_fall_back_safely_to_template(
        self, monkeypatch, tmp_path: Path, mode: str
    ):
        monkeypatch.setenv("LLM_API_KEY", "sk-failing-key")
        monkeypatch.setenv("LLM_BASE_URL", "https://llm.mock.local/v1")

        def handler(request: httpx.Request) -> httpx.Response:
            if mode == "http_500":
                return httpx.Response(500, json={"error": "upstream error"})
            if mode == "connect_error":
                raise httpx.ConnectError("LLM unreachable", request=request)
            if mode == "invalid_json":
                return httpx.Response(
                    200,
                    json={"choices": [{"message": {"content": "not valid json {{"}}]},
                )
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps({"title_ru": "Only RU title"})
                            }
                        }
                    ]
                },
            )

        game = _sample_game(title="Starfield", edition="Standard")
        portal_url = "https://portal.example.com/redeem"

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            copy = await generate_listing_copy(
                game,
                portal_url,
                httpx_client=http,
                env_file=tmp_path / ".env",
            )

        assert copy.used_llm is False
        assert "Starfield" in copy.title_en
        assert "Starfield" in copy.title_ru
        assert portal_url not in copy.description_en
        assert portal_url not in copy.description_ru
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_en
        assert OFFICIAL_XBOX_REDEEM_URL in copy.description_ru


# ============================================================
#  3. generate_cover_image — Download, Fallback & Badges
# ============================================================


class TestGenerateCoverImage:
    @pytest.mark.asyncio
    async def test_none_cover_url_renders_dark_fallback_png_without_http(self):
        def fail_if_called(request: httpx.Request) -> httpx.Response:
            raise AssertionError("No HTTP request should occur when cover_url is None")

        async with httpx.AsyncClient(transport=httpx.MockTransport(fail_if_called)) as http:
            png_bytes = await generate_cover_image(
                None,
                "Elden Ring: Shadow of the Erdtree",
                "Deluxe",
                httpx_client=http,
            )

        assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
        with Image.open(BytesIO(png_bytes)) as img:
            assert img.format == "PNG"
            assert img.size == (800, 800)
            # Center-ish dark background should remain predominantly dark
            r, g, b = img.getpixel((400, 120))
            assert max(r, g, b) < 80

    @pytest.mark.asyncio
    async def test_downloads_cover_image_and_overlays_badges(self):
        source_jpeg = _make_solid_image_bytes((220, 40, 40), size=(1200, 600), fmt="JPEG")
        seen_urls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_urls.append(str(request.url))
            assert urlparse(str(request.url)).path == "/boxart.jpg"
            return httpx.Response(
                200,
                content=source_jpeg,
                headers={"content-type": "image/jpeg"},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            png_bytes = await generate_cover_image(
                "https://cdn.example.com/boxart.jpg",
                "Halo Infinite",
                "Campaign",
                httpx_client=http,
            )

        assert seen_urls == ["https://cdn.example.com/boxart.jpg"]
        assert COVER_BADGES == ("XBOX SERIES X|S", "25-DIGIT KEY", "US • INSTANT")

        with Image.open(BytesIO(png_bytes)) as img:
            assert img.format == "PNG"
            assert img.size == (800, 800)
            # Center retains downloaded bright-red source art
            cr, cg, cb = img.getpixel((400, 400))
            assert cr > 180 and cg < 80 and cb < 80
            # Badge pill fills in top-left, bottom-left, bottom-right, and edition top-right
            tl_bg = img.getpixel((38, 38))
            tr_bg = img.getpixel((762, 38))
            bl_bg = img.getpixel((38, 762))
            br_bg = img.getpixel((762, 762))
            assert tl_bg[1] > tl_bg[0]  # green XBOX SERIES X|S badge
            assert tr_bg[0] < 60 and tr_bg[2] < 80  # dark Campaign Edition pill
            assert bl_bg[2] > bl_bg[0]  # dark slate 25-DIGIT KEY badge
            assert br_bg[1] > br_bg[0]  # green US • INSTANT badge
            # Crisp white badge text pixels exist inside top-left pill
            tl_crop = img.crop((45, 36, 250, 72))
            get_pixels = getattr(tl_crop, "get_flattened_data", tl_crop.getdata)
            assert any(r > 230 and g > 230 and b > 230 for r, g, b in get_pixels())

    @pytest.mark.asyncio
    async def test_default_args_work_without_httpx_client(self, monkeypatch, tmp_path: Path):
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("DRY_RUN=true\n", encoding="utf-8")

        game = _sample_game(title="DOOM Eternal", edition="Standard")
        copy = await generate_listing_copy(game, "https://portal.example.com/redeem")
        assert copy.used_llm is False
        assert "DOOM Eternal" in copy.title_en

        png_bytes = await generate_cover_image(None, "DOOM Eternal", None)
        assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure_mode", ["http_404", "connect_error", "corrupt_bytes"])
    async def test_offline_or_corrupt_cover_falls_back_cleanly(self, failure_mode: str):
        def handler(request: httpx.Request) -> httpx.Response:
            if failure_mode == "http_404":
                return httpx.Response(404, text="Not Found")
            if failure_mode == "connect_error":
                raise httpx.ConnectError("Network down", request=request)
            return httpx.Response(200, content=b"<html>not an image</html>")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            png_bytes = await generate_cover_image(
                "https://cdn.example.com/broken.png",
                "Very Long Game Title With Many Words That Wraps Cleanly Across Multiple Lines",
                None,
                httpx_client=http,
            )

        assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
        with Image.open(BytesIO(png_bytes)) as img:
            assert img.format == "PNG"
            assert img.size == (800, 800)


class TestTitlePlatformDeduplicationAndLimits:
    """Regression tests ensuring embedded Xbox platform strings are never duplicated or truncated past KEY."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "raw_title",
        [
            "EA SPORTS FC™ 27 Ultimate Edition XBOX One & XBOX Series X|S",
            "EA SPORTS FC 27 Ultimate Edition (Xbox One / Xbox Series X|S)",
            "EA SPORTS FC 27 - Xbox Series X|S & Xbox One",
        ],
    )
    async def test_fc27_embedded_platform_noise_stripped_and_key_preserved(
        self, monkeypatch, tmp_path: Path, raw_title: str
    ):
        from src.modules.digiseller_client.listing_generator import MAX_TITLE_LENGTH

        monkeypatch.delenv("LLM_API_KEY", raising=False)
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("DRY_RUN=true\n", encoding="utf-8")

        game = _sample_game(title=raw_title, edition="Ultimate")
        copy = await generate_listing_copy(game, "https://portal.example.com/redeem")

        assert copy.used_llm is False
        assert MAX_TITLE_LENGTH == 100
        assert len(copy.title_en) <= MAX_TITLE_LENGTH
        assert len(copy.title_ru) <= MAX_TITLE_LENGTH
        assert copy.title_en.lower().count("xbox") == 1
        assert copy.title_ru.lower().count("xbox") == 1
        assert copy.title_en.lower().count("series x|s") == 1
        assert copy.title_ru.lower().count("series x|s") == 1
        assert "key" in copy.title_en.lower()
        assert "ключ" in copy.title_ru.lower()
        assert "(US)" in copy.title_en
        assert "(US)" in copy.title_ru

        assert copy.title_en.lower().count("ultimate") == 1

    def test_very_long_title_with_xbox_noise_stays_under_100_chars_and_keeps_key(self):
        from src.modules.digiseller_client.listing_generator import (
            MAX_TITLE_LENGTH,
            build_template_listing_copy,
        )

        long_game = _sample_game(
            title=(
                "Extremely Long Tactical Role Playing Odyssey Anniversary Collector "
                "Xbox One & Xbox Series X|S (Xbox)"
            ),
            edition="Deluxe",
        )
        copy = build_template_listing_copy(long_game)

        assert len(copy.title_en) <= MAX_TITLE_LENGTH
        assert len(copy.title_ru) <= MAX_TITLE_LENGTH
        assert copy.title_en.lower().count("xbox") == 1
        assert copy.title_ru.lower().count("xbox") == 1
        assert "key" in copy.title_en.lower()
        assert "ключ" in copy.title_ru.lower()
        assert "(US)" in copy.title_en
        assert "(US)" in copy.title_ru


    @pytest.mark.asyncio
    async def test_llm_title_with_duplicated_platform_and_overlength_is_cleaned(
        self, monkeypatch, tmp_path: Path
    ):
        from src.modules.digiseller_client.listing_generator import MAX_TITLE_LENGTH

        monkeypatch.setenv("LLM_API_KEY", "sk-test-123")
        monkeypatch.setenv("LLM_BASE_URL", "https://llm.test/v1")
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text("DRY_RUN=true\n", encoding="utf-8")

        def handler(request: httpx.Request) -> httpx.Response:
            payload = {
                "title_en": (
                    "EA SPORTS FC 27 Ultimate Edition Xbox One & Xbox Series X|S "
                    "— Xbox Series X|S KEY (US) " + "Limited Bonus Offer " * 3
                ),
                "title_ru": (
                    "EA SPORTS FC 27 Ultimate Edition Xbox One & Xbox Series X|S "
                    "— КЛЮЧ Xbox Series X|S (US) " + "Бонусное издание " * 3
                ),
                "description_en": "Official 25-digit US key.",
                "description_ru": "Официальный 25-значный ключ US.",
            }
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": json.dumps(payload)}}]},
            )

        game = _sample_game(
            title="EA SPORTS FC™ 27 Ultimate Edition XBOX One & XBOX Series X|S",
            edition="Ultimate",
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            copy = await generate_listing_copy(game, "https://portal.example.com/r", httpx_client=http)

        assert copy.used_llm is True
        assert len(copy.title_en) <= MAX_TITLE_LENGTH
        assert len(copy.title_ru) <= MAX_TITLE_LENGTH
        assert copy.title_en.lower().count("xbox") == 1
        assert copy.title_ru.lower().count("xbox") == 1
        assert "key" in copy.title_en.lower()
        assert "ключ" in copy.title_ru.lower()
        assert "(US)" in copy.title_en
        assert "(US)" in copy.title_ru

    @pytest.mark.parametrize(
        "raw_title,edition_in,forbidden",
        [
            ("Dying Light 2: Stay Human - Reloaded Edition", "Standard", "Standard Edition"),
            ("Dying Light 2: Stay Human - Reloaded Edition", "Reloaded Edition", "Standard Edition"),
            ("Borderlands 3: Game of the Year Edition", "Standard", "Standard Edition"),
            ("Witcher 3: Complete Edition", "Standard", "Standard Edition"),
            ("Metro Saga Bundle", "Standard", "Standard Edition"),
            ("Spyro Reignited Trilogy", "Standard", "Standard Edition"),
            ("Dark Souls Remastered", "Standard", "Standard Edition"),
            ("Death Stranding Director's Cut", "Standard", "Standard Edition"),
            ("Ori Definitive Edition", "Standard", "Standard Edition"),
            ("Metro Exodus Enhanced Edition", "Standard", "Standard Edition"),
            ("Halo: The Master Chief Collection", "Standard", "Standard Edition"),
            ("Fallout 4 GOTY", "Standard", "Standard Edition"),
        ],
    )
    async def test_no_redundant_standard_edition_on_edition_or_bundle_titles(
        self, monkeypatch, tmp_path: Path, raw_title: str, edition_in: str, forbidden: str
    ):
        from src.modules.digiseller_client.listing_generator import COMPACT_TITLE_LENGTH

        monkeypatch.delenv("LLM_API_KEY", raising=False)
        monkeypatch.chdir(tmp_path)
        game = _sample_game(title=raw_title, edition=edition_in)
        copy = await generate_listing_copy(game, "https://portal.example.com/redeem")

        assert forbidden.lower() not in copy.title_en.lower()
        assert forbidden.lower() not in copy.title_ru.lower()
        assert len(copy.title_en) <= COMPACT_TITLE_LENGTH
        assert len(copy.title_ru) <= COMPACT_TITLE_LENGTH
        assert "key" in copy.title_en.lower()
        assert "ключ" in copy.title_ru.lower()
        assert "(US)" in copy.title_en
        assert "(US)" in copy.title_ru
        # Reloaded Edition must appear at most once
        if "reloaded edition" in raw_title.lower():
            assert copy.title_en.lower().count("reloaded edition") == 1

