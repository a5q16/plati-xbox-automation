"""
tests/test_digiseller_client.py
===============================
Mocked unit tests for Fernet crypto helpers, DigisellerAuth token cache/SHA-256
signing, DRY_RUN enforcement, PANIC_STOP emergency pause behavior, and DigisellerClient
verified endpoints.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from decimal import Decimal
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet, InvalidToken

from src.core.config import settings
from src.core.crypto import decrypt, encrypt, get_encryption_key
from src.core.exceptions import (
    DigisellerAPIError,
    DigisellerPaymentUnverifiedError,
    PanicStopError,
)
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient


# ============================================================
#  1. Fernet Crypto Tests
# ============================================================


class TestCrypto:
    def test_encrypt_decrypt_roundtrip_and_key_loading(self, monkeypatch):
        key = Fernet.generate_key()
        secret = "P@ssw0rd-Токен-🔑-123!"

        ciphertext = encrypt(secret, key)
        assert isinstance(ciphertext, str)
        assert ciphertext != secret
        assert decrypt(ciphertext, key) == secret

        # Empty string round-trip
        assert decrypt(encrypt("", key), key) == ""

        # Wrong key must fail
        other_key = Fernet.generate_key()
        with pytest.raises(InvalidToken):
            decrypt(ciphertext, other_key)

        # Settings key loading
        monkeypatch.setattr(settings, "ENCRYPTION_KEY", key.decode("ascii"))
        loaded = get_encryption_key()
        assert loaded == key
        assert decrypt(encrypt("totp-secret", loaded), loaded) == "totp-secret"

    def test_get_encryption_key_rejects_missing_or_invalid(self, monkeypatch):
        monkeypatch.setattr(settings, "ENCRYPTION_KEY", "")
        with pytest.raises(ValueError):
            get_encryption_key()

        monkeypatch.setattr(settings, "ENCRYPTION_KEY", "not-a-valid-fernet-key")
        with pytest.raises(ValueError):
            get_encryption_key()


# ============================================================
#  2. DigisellerAuth Token Caching & SHA-256 Sign Tests
# ============================================================


class TestDigisellerAuth:
    @pytest.mark.asyncio
    async def test_sha256_sign_caching_and_early_refresh(self, monkeypatch):
        seller_id = 123456
        api_key = "secret_api_key_xyz"
        fake_now = {"wall": 1700000000.0, "mono": 1000.0}

        monkeypatch.setattr("src.modules.digiseller_client.auth.time.time", lambda: fake_now["wall"])
        monkeypatch.setattr(
            "src.modules.digiseller_client.auth.time.monotonic", lambda: fake_now["mono"]
        )

        login_calls: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            assert request.method == "POST"
            assert urlparse(str(request.url)).path == "/api/apilogin"
            body = json.loads(request.content.decode("utf-8"))
            login_calls.append(body)
            return httpx.Response(
                200,
                json={"retval": 0, "desc": "", "token": f"tok-{len(login_calls)}"},
            )

        auth = DigisellerAuth(seller_id=seller_id, api_key=api_key)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            # Concurrent initial calls must share a single apilogin request via asyncio.Lock
            tokens = await asyncio.gather(*(auth.get_token(http=http) for _ in range(5)))
            assert tokens == ["tok-1"] * 5
            assert len(login_calls) == 1

            # Verify exact SHA-256 signature: sha256(api_key + str(timestamp)).hexdigest()
            expected_ts = 1700000000
            expected_sign = hashlib.sha256(f"{api_key}{expected_ts}".encode("utf-8")).hexdigest()
            assert login_calls[0] == {
                "seller_id": seller_id,
                "timestamp": expected_ts,
                "sign": expected_sign,
            }

            # At +839s (1s before 60s early-refresh window of 900s TTL), token is still cached
            fake_now["mono"] = 1839.0
            assert await auth.get_token(http=http) == "tok-1"
            assert len(login_calls) == 1

            # At +840s (60s before 900s expiry), token must refresh proactively
            fake_now["wall"] = 1700000840.0
            fake_now["mono"] = 1840.0
            assert await auth.get_token(http=http) == "tok-2"
            assert len(login_calls) == 2

    @pytest.mark.asyncio
    async def test_auth_error_raises_digiseller_api_error(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"retval": -2, "desc": "Invalid sign"})

        auth = DigisellerAuth(seller_id=123456, api_key="bad_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            with pytest.raises(DigisellerAPIError) as exc_info:
                await auth.get_token(http=http)
            assert exc_info.value.code == -2


# ============================================================
#  3. DigisellerClient Safety (DRY_RUN, PANIC_STOP) & Endpoints
# ============================================================


class TestDigisellerClient:
    @pytest.mark.asyncio
    async def test_dry_run_blocks_all_mutating_writes(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", True)
        recorded_requests: list[tuple[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            recorded_requests.append((request.method, urlparse(str(request.url)).path))
            raise AssertionError("External HTTP write must not occur when DRY_RUN=True")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            pid = await client.create_uniquefixed_product(
                name="Elden Ring Xbox Key (US)",
                price_usd=Decimal("39.99"),
                category_id=10,
                description="25-digit US key",
                subcategory_id=20,
                image_url="https://example.com/cover.jpg",
            )
            assert pid == 0

            await client.configure_delivery_form(555, "https://fulfill.example.com/deliver")
            await client.set_code_count(555, -1)
            await client.attach_platform_category(555, 777)
            await client.upload_preview_image(555, "https://example.com/cover.jpg")
            await client.set_product_active(555, False)
            await client.set_product_active(555, True)
            await client.update_prices_bulk({555: Decimal("34.99")})
            await client.reply_to_order_chat("INV-99", "Your key is ready.")

        assert recorded_requests == []

    @pytest.mark.asyncio
    async def test_panic_stop_blocks_writes_but_allows_emergency_pause(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        calls: list[tuple[str, str, dict]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            body = json.loads(request.content.decode("utf-8")) if request.content else {}
            calls.append((request.method, path, body))
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "live-tok"})
            if path == "/api/product/edit/V2/status":
                return httpx.Response(200, json={"retval": 0})
            raise AssertionError(f"Unexpected write path during PANIC_STOP: {path}")

        async def panic_active() -> bool:
            return True

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http, panic_checker=panic_active)

            # Normal mutating operations MUST raise PanicStopError
            with pytest.raises(PanicStopError):
                await client.create_uniquefixed_product(
                    "Test", Decimal("20.00"), 1, "25-digit key"
                )
            with pytest.raises(PanicStopError):
                await client.update_prices_bulk({900: Decimal("19.99")})
            with pytest.raises(PanicStopError):
                await client.set_product_active(900, True)
            with pytest.raises(PanicStopError):
                await client.reply_to_order_chat("INV-1", "hi")

            # Emergency pause (is_active=False) MUST succeed even when PANIC_STOP is active!
            await client.set_product_active(900, False)

        assert [path for _, path, _ in calls] == [
            "/api/apilogin",
            "/api/product/edit/V2/status",
        ]
        assert calls[1][2] == {"new_status": "disabled", "products": [900]}

    @pytest.mark.asyncio
    async def test_verify_unique_code_paid_unpaid_and_invalid(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", True)  # verify is read-only and works in DRY_RUN

        responses = {
            "PAID123": (200, {"retval": 0, "paid": 1, "id_goods": 777, "inv": "INV-777"}),
            "UNPAID1": (200, {"retval": 0, "paid": 0, "id_goods": 777}),
            "BADRET1": (200, {"retval": -4, "retdesc": "Code not found"}),
            "NOTFND1": (404, {"retval": -4}),
        }

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-verify"})
            if path.startswith("/api/purchases/unique-code/"):
                code = path.rsplit("/", 1)[-1]
                qs = parse_qs(urlparse(str(request.url)).query)
                assert qs.get("token") == ["tok-verify"]
                status_code, payload = responses[code]
                return httpx.Response(status_code, json=payload)
            raise AssertionError(f"Unexpected path: {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            ok_data = await client.verify_unique_code("PAID123", expected_product_id=777)
            assert ok_data["paid"] == 1
            assert ok_data["inv"] == "INV-777"

            with pytest.raises(DigisellerPaymentUnverifiedError):
                await client.verify_unique_code("PAID123", expected_product_id=999)

            with pytest.raises(DigisellerPaymentUnverifiedError):
                await client.verify_unique_code("UNPAID1")

            with pytest.raises(DigisellerPaymentUnverifiedError):
                await client.verify_unique_code("BADRET1")

            with pytest.raises(DigisellerPaymentUnverifiedError):
                await client.verify_unique_code("NOTFND1")

    @pytest.mark.asyncio
    async def test_digiseller_client_endpoints_happy_path(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        seen: list[tuple[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            seen.append((request.method, path))

            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-live"})
            if path == "/api/product/create/uniquefixed":
                body = json.loads(request.content.decode("utf-8"))
                assert body["content_type"] == "DigisellerCode"
                assert body["price"] == {"price": 24.5, "currency": "USD"}
                return httpx.Response(200, json={"retval": 0, "content": {"product_id": 888001}})
            if path == "/api/product/content/update/form":
                body = json.loads(request.content.decode("utf-8"))
                assert body["product_id"] == 888001
                assert body["address"] == "https://deliver.example.com/redeem"
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/product/content/code/count":
                if request.method == "GET":
                    return httpx.Response(200, json={"retval": 0, "content": {"count": 12}})
                body = json.loads(request.content.decode("utf-8"))
                assert body["count"] == -1
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/dictionary/platforms/categories/1":
                return httpx.Response(200, json={"retval": 0, "content": [{"id": 50, "name": "Xbox"}]})
            if path == "/api/dictionary/platforms/subcategories/50":
                return httpx.Response(200, json={"retval": 0, "content": [{"id": 51, "name": "Keys"}]})
            if path == "/api/product/platform/category/add/888001/51":
                return httpx.Response(200, json={"retval": 0})
            if path == "/cover.jpg":
                return httpx.Response(200, content=b"\xff\xd8\xff", headers={"content-type": "image/jpeg"})
            if path == "/api/product/preview/add/images/888001":
                assert b"cover.jpg" in request.content
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/product/edit/prices":
                body = json.loads(request.content.decode("utf-8"))
                assert body == [{"product_id": 888001, "price": 23.95}]
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/seller-sells/v2":
                return httpx.Response(200, json={"retval": 0, "rows": [{"invoice_id": "INV-1"}]})
            if path == "/api/debates/v2":
                if request.method == "GET":
                    return httpx.Response(200, json={"retval": 0, "items": [{"message": "Hi"}]})
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/products/list2":
                body = json.loads(request.content.decode("utf-8"))
                assert body["base_currency"] == "USD"
                assert body["ids"] == [888001]
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "products": [
                            {
                                "id": 888001,
                                "name": "Alan Wake 2 Xbox Key US",
                                "base_currency": "USD",
                                "base_price": "23.95",
                                "category_id": 50,
                                "is_available": 1,
                                "num_in_stock": 99,
                                "cnt_sell": 14,
                            }
                        ],
                    },
                )
            if path == "/api/reviews":
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "reviews": {
                            "review": [
                                {"id": 1, "invoice_id": "INV-1", "good": 888001, "type": "good"}
                            ]
                        },
                    },
                )
            raise AssertionError(f"Unexpected request: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            pid = await client.create_uniquefixed_product(
                "Alan Wake 2 Xbox Key US", Decimal("24.50"), 50, "25-digit US key"
            )
            assert pid == 888001

            await client.configure_delivery_form(pid, "https://deliver.example.com/redeem")
            assert await client.get_code_count(pid) == 12
            await client.set_code_count(pid, -1)

            cats = await client.get_platform_categories(1)
            assert cats == [{"id": 50, "name": "Xbox"}]
            subcats = await client.get_platform_subcategories(50)
            assert subcats == [{"id": 51, "name": "Keys"}]
            await client.attach_platform_category(pid, 51)

            await client.upload_preview_image(pid, "https://cdn.example.com/cover.jpg")
            await client.update_prices_bulk({pid: Decimal("23.95")})

            sales = await client.get_recent_sales()
            assert sales["rows"] == [{"invoice_id": "INV-1"}]

            msgs = await client.get_order_chat_messages("INV-1")
            assert msgs == [{"message": "Hi"}]
            await client.reply_to_order_chat("INV-1", "Delivered!")

            bulk = await client.get_bulk_products_info([pid])
            assert pid in bulk
            assert bulk[pid].price_usd == Decimal("23.95")
            assert bulk[pid].sales_count == 14
            assert bulk[pid].code_count == 99

            assert await client.check_positive_review(invoice_id="INV-1", product_id=pid) is True
            assert await client.check_positive_review(invoice_id="INV-999", product_id=pid) is False
            assert await client.check_positive_review(product_id=pid) is True

        assert ("POST", "/api/product/create/uniquefixed") in seen
        assert ("POST", "/api/products/list2") in seen
        assert ("GET", "/api/reviews") in seen

    @pytest.mark.asyncio
    async def test_configure_delivery_form_payload_msk_sales_tz_and_activation_option(
        self, monkeypatch
    ):
        from datetime import datetime, timezone
        from src.core.exceptions import DigisellerAPIError

        monkeypatch.setattr(settings, "DRY_RUN", False)
        seen_calls: list[tuple[str, str, dict]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            body = json.loads(request.content.decode("utf-8")) if request.content else {}
            seen_calls.append((request.method, path, body))

            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-form-opt"})
            if path == "/api/product/content/update/form":
                assert body == {
                    "product_id": 6420751,
                    "address": "https://plati-xbox-automation.vercel.app/redeem",
                    "method": "JSON",
                    "encoding": "UTF8",
                    "options": True,
                    "answer": False,
                }
                return httpx.Response(200, json={"retval": 0})
            if path == "/api/products/options":
                assert body["product_id"] == 6420751
                assert body["type"] == "checkbox"
                assert body["required"] is False
                assert body["modifier_visible"] is True
                assert body["name"] == [
                    {"locale": "en-US", "value": "Need help activating the key on your account?"},
                    {"locale": "ru-RU", "value": "Нужна помощь с активацией ключа на ваш аккаунт?"},
                ]
                assert body["variants"] == [
                    {
                        "name": [
                            {"locale": "en-US", "value": "YES"},
                            {"locale": "ru-RU", "value": "ДА"},
                        ],
                        "type": "priceplus",
                        "rate": 2.0,
                        "default": False,
                        "order": 1,
                    }
                ]
                return httpx.Response(200, json={"retval": 0, "option_id": 5001})
            if path == "/api/seller-sells/v2":
                # UTC 12:00:00 -> MSK (UTC+3) 15:00:00
                assert body["date_start"] == "2026-12-07 15:00:00"
                assert body["date_finish"] == "2026-12-07 16:30:00"
                return httpx.Response(200, json={"retval": 0, "rows": []})
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            # Scheme-less / padded URL normalized cleanly to https://...
            await client.configure_delivery_form(
                6420751, "  'plati-xbox-automation.vercel.app/redeem'  "
            )
            with pytest.raises(DigisellerAPIError):
                await client.configure_delivery_form(6420751, "ftp://bad-scheme.example")

            res_opt = await client.create_activation_help_option(6420751, Decimal("2.00"))
            assert res_opt["option_id"] == 5001

            await client.list_seller_sales(
                date_start=datetime(2026, 12, 7, 12, 0, 0, tzinfo=timezone.utc),
                date_finish=datetime(2026, 12, 7, 13, 30, 0, tzinfo=timezone.utc),
            )

        # Verify DRY_RUN=True skips create_activation_help_option network call
        monkeypatch.setattr(settings, "DRY_RUN", True)
        seen_calls.clear()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            dry_client = DigisellerClient(auth, http)
            dry_res = await dry_client.create_activation_help_option(6420751, Decimal("2.00"))
            assert dry_res["dry_run"] is True
        assert seen_calls == []

    @pytest.mark.asyncio
    async def test_update_prices_bulk_and_edits_handle_non_json_http_200(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        price_responses = iter(
            [
                httpx.Response(200, text=""),
                httpx.Response(200, text="<response><retval>0</retval></response>"),
                httpx.Response(200, text="OK"),
                httpx.Response(200, text="<response><retval>-1</retval><retdesc>Bad</retdesc></response>"),
                httpx.Response(200, text="<html><body><h1>500 Error</h1></body></html>"),
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-nonjson"})
            if path in ("/api/product/edit/prices", "/api/product/edit/V2/status"):
                return next(price_responses)
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            await client.update_prices_bulk({6420751: Decimal("29.99")})
            await client.update_prices_bulk({6420751: Decimal("30.99")})
            await client.set_product_active(6420751, True)

            with pytest.raises(DigisellerAPIError):
                await client.update_prices_bulk({6420751: Decimal("31.99")})

            with pytest.raises(DigisellerAPIError):
                await client.update_prices_bulk({6420751: Decimal("32.99")})

    @pytest.mark.asyncio
    async def test_activation_help_option_omits_comment_and_falls_back_to_two_step_variants(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        seen_calls: list[tuple[str, dict]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-opt-fallback"})
            body = json.loads(request.content.decode("utf-8")) if request.content else {}
            seen_calls.append((path, body))
            if path == "/api/products/options":
                assert "comment" not in body
                assert body["type"] == "checkbox"
                assert body["separate_content"] is False
                assert body["required"] is False
                assert body["modifier_visible"] is True
                if "variants" in body:
                    return httpx.Response(
                        400,
                        json={
                            "retval": -1,
                            "retdesc": "Validation error",
                            "errors": [
                                {
                                    "code": "variant-1",
                                    "message": [{"locale": "en-US", "value": "Invalid inline variant"}],
                                }
                            ],
                        },
                    )
                return httpx.Response(200, json={"retval": 0, "content": {"option_id": 7535091}})
            if path == "/api/products/options/7535091/variants":
                assert body == {
                    "variants": [
                        {
                            "name": [
                                {"locale": "en-US", "value": "YES"},
                                {"locale": "ru-RU", "value": "ДА"},
                            ],
                            "type": "priceplus",
                            "rate": 2.0,
                            "default": False,
                            "order": 1,
                        }
                    ]
                }
                return httpx.Response(200, json={"retval": 0, "content": [{"variant_id": 43917998}]})
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)
            res = await client.create_activation_help_option(6496210, Decimal("2.00"))

        assert res["option_id"] == 7535091
        assert res["variants_result"] == [{"variant_id": 43917998}]
        assert [p for p, _ in seen_calls] == [
            "/api/products/options",
            "/api/products/options",
            "/api/products/options/7535091/variants",
        ]

    @pytest.mark.asyncio
    async def test_http_error_and_validation_errors_preserve_error_codes_and_messages(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        option_posts = {"count": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-err"})
            if path == "/api/products/options":
                option_posts["count"] += 1
                return httpx.Response(
                    400,
                    json={
                        "retval": -1,
                        "retdesc": "Validation error",
                        "errors": [
                            {
                                "code": "product-0",
                                "message": [{"locale": "en-US", "value": "Product not found"}],
                            }
                        ],
                    },
                )
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)
            with pytest.raises(DigisellerAPIError) as exc_info:
                await client.create_activation_help_option(9999999, Decimal("2.00"))

        # product-0 must raise cleanly without triggering 2-step fallback
        assert option_posts["count"] == 1
        assert "product-0" in str(exc_info.value)
        assert "Product not found" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_get_platform_categories_defaults_to_plati_and_retries_legacy_id_1(self):
        seen_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            seen_paths.append(path)
            if path == "/api/dictionary/platforms/categories/1":
                return httpx.Response(
                    400,
                    json={
                        "retval": -1,
                        "retdesc": "Validation error",
                        "errors": [
                            {
                                "code": "marketplace-2",
                                "message": [{"locale": "en-US", "value": "Platform not found"}],
                            }
                        ],
                    },
                )
            if path == "/api/dictionary/platforms/categories/plati":
                return httpx.Response(
                    200,
                    json={
                        "retval": 0,
                        "content": [
                            {
                                "id": 21794,
                                "name": [{"locale": "en-US", "value": "EA Sports FC (FIFA)"}],
                            }
                        ],
                    },
                )
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)
            cats_default = await client.get_platform_categories()
            cats_legacy = await client.get_platform_categories(1)

        assert cats_default[0]["id"] == 21794
        assert cats_legacy[0]["id"] == 21794
        assert seen_paths == [
            "/api/dictionary/platforms/categories/plati",
            "/api/dictionary/platforms/categories/1",
            "/api/dictionary/platforms/categories/plati",
        ]

    @pytest.mark.asyncio
    async def test_verify_unique_code_accepts_live_digiseller_schema_without_paid_flag(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings, "DRY_RUN", False)

        # Synthetic payloads mirroring Digiseller's live GET /api/purchases/unique-code/{code} schema
        responses = {
            "A1B2C3D4E5F60718": (
                200,
                {
                    "retval": 0,
                    "retdesc": None,
                    "inv": 99887766,
                    "id_goods": 6420751,
                    "amount": 34.99,
                    "profit": 33.24,
                    "type_curr": "WMT",
                    "amount_usd": 34.99,
                    "date_pay": "2026-12-08 18:10:00",
                    "method": "WebMoney",
                    "email": "buyer@example.com",
                    "name_invoice": "Synthetic Game Key",
                    "lang": "ru-RU",
                    "agent_id": 0,
                    "agent_percent": 0.0,
                    "query_string": "",
                    "unit_goods": None,
                    "cnt_goods": 1.0,
                    "unique_code_state": {
                        "state": 1,
                        "options": 0,
                        "date_check": "",
                        "date_confirmed": "",
                        "date_delivery": "",
                    },
                    "options": [],
                },
            ),
            "CAFEBABE12345678": (
                200,
                {
                    "retval": 0,
                    "retdesc": None,
                    "inv": 99887767,
                    "id_goods": 6420751,
                    "amount_usd": 34.99,
                    "date_pay": "2026-12-08 18:12:00",
                    "unique_code_state": {
                        "state": 3,
                        "options": 3,
                        "date_check": "2026-12-08 18:12:05",
                        "date_confirmed": "2026-12-08 18:15:00",
                        "date_delivery": "2026-12-08 18:13:00",
                    },
                },
            ),
            "BADSTATE44444444": (
                200,
                {
                    "retval": 0,
                    "inv": 99887768,
                    "id_goods": 6420751,
                    "date_pay": "2026-12-08 18:12:00",
                    "unique_code_state": {"state": 4, "date_refuted": "2026-12-08 18:20:00"},
                },
            ),
            "MISSINGINV000000": (
                200,
                {
                    "retval": 0,
                    "inv": 0,
                    "id_goods": 6420751,
                    "unique_code_state": {"state": 1},
                },
            ),
        }

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-real-schema"})
            if path.startswith("/api/purchases/unique-code/"):
                code = path.rsplit("/", 1)[-1]
                status_code, payload = responses[code]
                return httpx.Response(status_code, json=payload)
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            res1 = await client.verify_unique_code("A1B2C3D4E5F60718", expected_product_id=6420751)
            assert res1["invoice_id"] == "99887766"
            assert res1["product_id"] == 6420751
            assert res1["unique_code_state"]["state"] == 1
            assert res1["raw"]["inv"] == 99887766
            assert "paid" not in res1["raw"]

            res3 = await client.verify_unique_code("CAFEBABE12345678")
            assert res3["invoice_id"] == "99887767"
            assert res3["unique_code_state"]["state"] == 3

            with pytest.raises(DigisellerPaymentUnverifiedError, match="refuted"):
                await client.verify_unique_code("BADSTATE44444444")

            with pytest.raises(DigisellerPaymentUnverifiedError, match="invoice"):
                await client.verify_unique_code("MISSINGINV000000")

    @pytest.mark.asyncio
    async def test_reply_to_chat_non_json_http_200_and_confirm_unique_code_delivery(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        seen: list[tuple[str, str, dict]] = []
        debate_responses = iter(
            [
                httpx.Response(200, text=""),
                httpx.Response(200, text="<response><retval>0</retval></response>"),
                httpx.Response(200, text="OK"),
                httpx.Response(200, text="<html><body>500 Error</body></html>"),
            ]
        )
        deliver_responses = iter(
            [
                httpx.Response(200, json={"retval": 0, "unique_code_state": {"state": 2}}),
                httpx.Response(200, text=""),
                httpx.Response(
                    400,
                    json={"retval": 4, "retdesc": "сообщение о доставке уже  ранее поступало"},
                ),
                httpx.Response(400, json={"retval": -1, "retdesc": "Cannot confirm"}),
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            qs = parse_qs(urlparse(str(request.url)).query)
            seen.append((request.method, path, qs))
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-chat-deliv"})
            if path == "/api/debates/v2" and request.method == "POST":
                return next(debate_responses)
            if path == "/api/purchases/unique-code/A1B2C3D4E5F60718/deliver":
                assert request.method == "PUT"
                assert qs.get("token") == ["tok-chat-deliv"]
                return next(deliver_responses)
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)

            await client.reply_to_chat("99887766", "Your key is ready.")
            await client.reply_to_order_chat("99887766", "Follow-up.")
            await client.reply_to_chat("99887766", "Plain text OK.")
            with pytest.raises(DigisellerAPIError):
                await client.reply_to_chat("99887766", "HTML fail")

            assert await client.confirm_unique_code_delivery("a1b2c3d4e5f60718") is True
            assert client.last_confirm_error is None
            assert await client.confirm_unique_code_delivery("A1B2C3D4E5F60718") is True
            assert client.last_confirm_error is None
            assert await client.confirm_unique_code_delivery("A1B2C3D4E5F60718") is True
            assert client.last_confirm_error is None
            assert await client.confirm_unique_code_delivery("A1B2C3D4E5F60718") is False
            assert client.last_confirm_error is not None
            assert "Cannot confirm" in client.last_confirm_error

        # DRY_RUN=True skips PUT /deliver and returns True
        monkeypatch.setattr(settings, "DRY_RUN", True)
        seen.clear()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            dry_client = DigisellerClient(auth, http)
            assert await dry_client.confirm_unique_code_delivery("A1B2C3D4E5F60718") is True
        assert seen == []

    @pytest.mark.asyncio
    async def test_create_uniquefixed_product_wires_automatic_verify_code(self, monkeypatch):
        monkeypatch.setattr(settings, "DRY_RUN", False)
        monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://portal.example.com/")
        bodies: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = urlparse(str(request.url)).path
            if path == "/api/apilogin":
                return httpx.Response(200, json={"retval": 0, "token": "tok-create-verify"})
            if path == "/api/product/create/uniquefixed":
                bodies.append(json.loads(request.content.decode("utf-8")))
                return httpx.Response(200, json={"retval": 0, "content": {"product_id": 778899}})
            raise AssertionError(f"Unexpected call: {request.method} {path}")

        auth = DigisellerAuth(seller_id=123456, api_key="api_key")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = DigisellerClient(auth, http)
            pid = await client.create_uniquefixed_product(
                name="Forza Horizon 5 — Xbox KEY (US)",
                price_usd=Decimal("29.99"),
                category_id=20887,
                description="Official 25-digit US key",
            )
            assert pid == 778899

            pid2 = await client.create_uniquefixed_product(
                name="Alan Wake 2 — Xbox KEY (US)",
                price_usd=Decimal("34.99"),
                category_id=20887,
                description="Official 25-digit US key",
                verify_url="https://custom-portal.example.com/redeem",
            )
            assert pid2 == 778899

        assert bodies[0]["verify_code"] == {
            "auto_verify": True,
            "verify_url": "https://portal.example.com/redeem",
        }
        assert bodies[1]["verify_code"] == {
            "auto_verify": True,
            "verify_url": "https://custom-portal.example.com/redeem",
        }


async def test_update_product_category_endpoint_and_dry_run(monkeypatch):
    """DigisellerClient.update_product_category sends UniqueFixed categories payload & honors DRY_RUN."""
    from src.modules.digiseller_client.auth import DigisellerAuth
    from src.modules.digiseller_client.client import DigisellerClient

    monkeypatch.setattr(settings, "DRY_RUN", False)

    seen_reqs: list[tuple[str, str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/api/apilogin" in url:
            return httpx.Response(200, json={"retval": 0, "token": "tok-cat-1"})
        if "/api/product/edit/uniquefixed/6512409" in url:
            body = json.loads(request.content.decode("utf-8"))
            seen_reqs.append((request.method, request.url.path, body))
            return httpx.Response(200, json={"retval": 0})
        raise AssertionError(f"Unexpected call: {request.method} {url}")

    auth = DigisellerAuth(seller_id=1460977, api_key="secret")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = DigisellerClient(auth, http)
        res = await client.update_product_category(6512409, 20887, subcategory_id=99)
        assert res["retval"] == 0
        assert len(seen_reqs) == 1
        assert seen_reqs[0][0] == "POST"
        assert seen_reqs[0][2] == {
            "categories": [{"owner": 1, "category_id": 20887, "cataloguer_category_id": 99}]
        }

        monkeypatch.setattr(settings, "DRY_RUN", True)
        dry_res = await client.update_product_category(6512409, 20887)
        assert dry_res["dry_run"] is True
        assert len(seen_reqs) == 1  # No live POST issued when DRY_RUN=True


async def test_fix_categories_audit_dry_run_apply_and_sync_repricer(monkeypatch, tmp_path):
    """
    Verify scripts/fix_categories.py:
      - Skips AUTO_SYNC_IGNORED:*, manual MANUAL*, and non-Xbox PSN listings.
      - --dry-run detects OK vs MISMATCH using Majority-Vote Consensus Category without mutating Plati.
      - --apply + --also-sync-repricer calls update_product_category ONLY on mismatches,
        auto-pins top 3–5 verified competitors, excludes flagged non-keys, and sets tiered LISTING_FLOOR
        without overwriting pre-existing manual floors.
    """
    from unittest.mock import AsyncMock, MagicMock
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from scripts.fix_categories import format_audit_table, run_fix_categories_audit
    from src.db.models import Base, DigisellerListing, MSAccount, MSAccountStatus, SystemSetting, XboxGame
    from src.modules.digiseller_client.client import DigisellerClient
    from src.modules.market_scanner.repricer import listing_floor_key, parse_competitor_id_list
    from src.modules.winner_finder.schemas import PlatiRawListing

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    db_file = tmp_path / "fix_cats.db"
    eng = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(eng, expire_on_commit=False)

    async with sf() as session:
        session.add(
            MSAccount(
                email="fc@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="totp",
                proxy_url="http://127.0.0.1:8888",
                balance_usd=500.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(product_id="9NRAYMAN0001", title="Rayman Legends", us_list_price_usd=19.99, us_sale_price_usd=5.99, is_on_sale=True),
                XboxGame(product_id="9NDL2GOOD002", title="Dying Light 2 Stay Human", us_list_price_usd=59.99, us_sale_price_usd=12.00, is_on_sale=True),
                XboxGame(product_id="9NIGNORED003", title="Ignored Title", us_list_price_usd=29.99, is_on_sale=False),
                XboxGame(product_id="MANUAL649621", title="PlayStation Plus Essential", us_list_price_usd=19.99, is_on_sale=False),
            ]
        )
        session.add_all(
            [
                DigisellerListing(digiseller_product_id=6512409, xbox_product_id="9NRAYMAN0001", current_price_usd=7.50, is_active=True, category_id=22594),
                DigisellerListing(digiseller_product_id=6512422, xbox_product_id="9NDL2GOOD002", current_price_usd=14.99, is_active=True, category_id=22693),
                DigisellerListing(digiseller_product_id=6400788, xbox_product_id="9NIGNORED003", current_price_usd=25.00, is_active=True, category_id=20887),
                DigisellerListing(digiseller_product_id=6496210, xbox_product_id="MANUAL649621", current_price_usd=15.00, is_active=True, category_id=21794),
            ]
        )
        session.add(SystemSetting(key="AUTO_SYNC_IGNORED:6400788", value="true"))
        session.add(SystemSetting(key=listing_floor_key(6512422), value="13.50"))  # Manual floor preserved!
        await session.commit()

    fake_tree = [
        {"id": 20887, "name": [{"locale": "en-US", "value": "Activation keys > Games > Miscellaneous"}], "can_add": True},
        {"id": 22594, "name": [{"locale": "en-US", "value": "Activation keys > Games > Divinity"}], "can_add": True},
        {"id": 22693, "name": [{"locale": "en-US", "value": "Activation keys > Games > Dying Light"}], "can_add": True},
    ]
    prod_data = {
        6512409: {"product": {"id": 6512409, "name": "Rayman Legends Xbox Key", "section_id": 22594}},
        6512422: {"product": {"id": 6512422, "name": "Dying Light 2 Xbox Key", "section_id": 22693}},
        # Rayman consensus -> 20887 (2 votes vs 0)
        6004596: {"product": {"id": 6004596, "name": "Rayman Legends Xbox 25-Digit Key", "section_id": 20887, "statistics": {"sales": 40}}},
        6484110: {"product": {"id": 6484110, "name": "Rayman Legends Xbox Key US", "section_id": 20887, "statistics": {"sales": 25}}},
        # Dying Light 2 consensus -> 22693
        6002718: {"product": {"id": 6002718, "name": "Dying Light 2 Stay Human Xbox Key", "section_id": 22693, "statistics": {"sales": 80}}},
        5483038: {"product": {"id": 5483038, "name": "Dying Light 2 Stay Human Key", "section_id": 22693, "statistics": {"sales": 60}}},
    }

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.get_platform_categories = AsyncMock(return_value=fake_tree)
    mock_digi.get_product_data = AsyncMock(side_effect=lambda pid: prod_data.get(int(pid)))
    mock_digi.update_product_category = AsyncMock(return_value={"retval": 0})

    class FakeDiscovery:
        async def _collect_option_c_competitors(self, xbox_game, *, cluster_seed_listings):
            if xbox_game.product_id == "9NRAYMAN0001":
                return (
                    {"id_cb": 11, "id_cs": [], "cataloguer_q": "Rayman Legends"},
                    [
                        PlatiRawListing(product_id=6004596, title="Rayman Legends Xbox Key", price_usd=Decimal("6.80"), sales_count=40, from_xbox_code_facet=True, description="Official 25-digit Xbox key"),
                        PlatiRawListing(product_id=6484110, title="Rayman Legends Xbox Key US", price_usd=Decimal("7.10"), sales_count=25, from_xbox_code_facet=True, description="Official 25-digit Xbox key"),
                        PlatiRawListing(product_id=990001, title="Rayman Legends Account Rental", price_usd=Decimal("1.99"), sales_count=5, from_xbox_code_facet=True, description="Account login sharing"),
                    ],
                )
            return (
                {"id_cb": 22, "id_cs": [], "cataloguer_q": "Dying Light 2"},
                [
                    PlatiRawListing(product_id=6002718, title="Dying Light 2 Stay Human Xbox Key", price_usd=Decimal("13.80"), sales_count=80, from_xbox_code_facet=True, description="Official 25-digit Xbox key"),
                    PlatiRawListing(product_id=5483038, title="Dying Light 2 Stay Human Xbox Key US", price_usd=Decimal("14.10"), sales_count=60, from_xbox_code_facet=True, description="Official 25-digit Xbox key"),
                ],
            )

    async with httpx.AsyncClient() as http:
        async with sf() as session:
            dry_report = await run_fix_categories_audit(
                session,
                digiseller_client=mock_digi,
                http_client=http,
                discovery=FakeDiscovery(),  # type: ignore[arg-type]
                apply=False,
                also_sync_repricer=False,
            )
            assert dry_report.total_scanned == 2
            assert dry_report.skipped_count == 2
            assert dry_report.mismatch_count == 1
            assert dry_report.ok_count == 1
            assert mock_digi.update_product_category.await_count == 0
            table = format_audit_table(dry_report)
            assert "6512409" in table and "MISMATCH" in table
            assert "6512422" in table and "OK" in table

            apply_report = await run_fix_categories_audit(
                session,
                digiseller_client=mock_digi,
                http_client=http,
                discovery=FakeDiscovery(),  # type: ignore[arg-type]
                apply=True,
                also_sync_repricer=True,
            )
            assert apply_report.applied_count == 1
            assert apply_report.repricer_synced_count == 2
            mock_digi.update_product_category.assert_awaited_once_with(6512409, 20887, subcategory_id=None)

            l_rayman = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6512409)
            )
            assert l_rayman is not None
            assert l_rayman.category_id == 20887
            assert parse_competitor_id_list(l_rayman.pinned_competitor_ids) == [6004596, 6484110]
            assert 990001 in parse_competitor_id_list(l_rayman.excluded_competitor_ids)

            rayman_floor = await session.get(SystemSetting, listing_floor_key(6512409))
            assert rayman_floor is not None
            assert Decimal(rayman_floor.value) >= Decimal("6.36")  # breakeven $5.36 + $1.00 (<$20 tier)
            # Manual floor on 6512422 was NOT overwritten
            dl2_floor = await session.get(SystemSetting, listing_floor_key(6512422))
            assert dl2_floor is not None and dl2_floor.value == "13.50"

    await eng.dispose()

