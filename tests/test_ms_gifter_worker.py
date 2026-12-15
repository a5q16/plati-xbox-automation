"""
tests/test_ms_gifter_worker.py
==============================
Unit tests for Module E (Assisted Manual Fulfillment + Outlook OAuth2 Auto-Capture):
  1. Account parser & Fernet encryption round-trip (Outlook OAuth2 & TOTP)
  2. /import_accs Telegram command & FSM bulk import with duplicate email/proxy checks
  3. Regex extraction of 25-char Xbox gift codes & 4-8 digit Microsoft security OTPs
  4. OutlookOAuthReader: DRY_RUN simulation, OAuth2 token exchange + IMAP XOAUTH2,
     and Microsoft Graph /me/messages fallback
  5. dispatch_assisted_order: account selection, idempotency, PANIC_STOP, card rendering
  6. complete_order_delivery: atomic DB/balance/quota updates, Digiseller chat delivery
     with RU/EN review bonus invite, admin confirmation, and strict idempotency
  7. Fulfillment Telegram router callbacks: pull_code, manual_code FSM, get_otp, switch_acc
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from email.message import EmailMessage
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from aiogram.types import CallbackQuery, Chat, InlineKeyboardMarkup, Message, Update, User
from cryptography.fernet import Fernet
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import settings
from src.core.crypto import decrypt, encrypt
from src.db.models import (
    Base,
    MSAccount,
    MSAccountStatus,
    Order,
    OrderStatus,
    SteamBonusKey,
    SystemSetting,
    XboxGame,
)
from src.modules.ms_gifter_worker.account_parser import (
    bulk_import_accounts,
    decode_secret_payload,
    decrypt_account_password,
    decrypt_account_secret,
    detect_account_auth_type,
    encode_manual_secret,
    encrypt_account_credentials,
    is_direct_proxy_url,
    make_direct_proxy_url,
    parse_account_line,
    parse_bulk_accounts,
)
from src.modules.ms_gifter_worker.account_selector import select_eligible_ms_account
from src.modules.ms_gifter_worker.assisted_fulfillment import (
    AUDIT_DELIVERIES_KEY,
    MANUAL_DELIVERED_IN_CHAT,
    cb_pull_code,
    complete_manual_order_without_chat,
    complete_order_delivery,
    dispatch_assisted_order,
    format_digiseller_delivery_message,
    format_family_delivery_offer_message,
    poll_and_deliver_xbox_code,
    send_family_delivery_offer,
)
from src.modules.ms_gifter_worker.outlook_oauth import (
    DRY_RUN_SECURITY_OTP,
    DRY_RUN_XBOX_GIFT_CODE,
    OutlookOAuthReader,
    extract_security_otp_from_text,
    extract_xbox_gift_code_from_text,
)
from src.modules.telegram_bot.bot import create_bot_and_dispatcher

ADMIN_ID = 987654321
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Test Bot double recording send_message, SendMessage, EditMessageText, and callbacks."""

    def __init__(self, bot_id: int = 123456) -> None:
        self.id = bot_id
        self.sent_messages: list[str] = []
        self.sent_payloads: list[dict[str, Any]] = []
        self.edited_messages: list[dict[str, Any]] = []
        self.answered_callbacks: list[str | None] = []
        self.session = MagicMock()
        self.session.close = AsyncMock()

    async def send_message(
        self,
        chat_id: int,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        parse_mode: str | None = None,
        **_: Any,
    ) -> MagicMock:
        self.sent_messages.append(text)
        self.sent_payloads.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_markup": reply_markup,
                "parse_mode": parse_mode,
            }
        )
        return MagicMock()

    async def edit_message_text(
        self,
        *,
        chat_id: int,
        message_id: int,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        parse_mode: str | None = None,
        **_: Any,
    ) -> MagicMock:
        self.edited_messages.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "reply_markup": reply_markup,
                "parse_mode": parse_mode,
            }
        )
        return MagicMock()

    async def __call__(self, method: object, request_timeout: object = None) -> MagicMock:
        if isinstance(method, SendMessage):
            self.sent_messages.append(method.text)
            markup = (
                method.reply_markup
                if isinstance(method.reply_markup, InlineKeyboardMarkup)
                else None
            )
            self.sent_payloads.append(
                {
                    "chat_id": int(method.chat_id),
                    "text": method.text,
                    "reply_markup": markup,
                    "parse_mode": method.parse_mode,
                }
            )
        elif isinstance(method, EditMessageText):
            markup = (
                method.reply_markup
                if isinstance(method.reply_markup, InlineKeyboardMarkup)
                else None
            )
            self.edited_messages.append(
                {
                    "chat_id": int(method.chat_id) if method.chat_id is not None else 0,
                    "message_id": int(method.message_id or 0),
                    "text": method.text,
                    "reply_markup": markup,
                    "parse_mode": method.parse_mode,
                }
            )
        elif isinstance(method, AnswerCallbackQuery):
            self.answered_callbacks.append(method.text)
        return MagicMock()


def make_message_update(
    text: str,
    *,
    user_id: int = ADMIN_ID,
    update_id: int = 1,
    message_id: int = 10,
) -> Update:
    return Update(
        update_id=update_id,
        message=Message(
            message_id=message_id,
            date=1700000000,
            chat=Chat(id=user_id, type="private"),
            from_user=User(id=user_id, is_bot=False, first_name="Admin"),
            text=text,
        ),
    )


def make_callback_update(
    data: str,
    *,
    user_id: int = ADMIN_ID,
    update_id: int = 2,
    message_id: int = 20,
    with_message: bool = True,
) -> Update:
    msg = (
        Message(
            message_id=message_id,
            date=1700000000,
            chat=Chat(id=user_id, type="private"),
            from_user=User(id=123456, is_bot=True, first_name="Bot"),
            text="Fulfillment card",
        )
        if with_message
        else None
    )
    return Update(
        update_id=update_id,
        callback_query=CallbackQuery(
            id=f"cb_{update_id}",
            from_user=User(id=user_id, is_bot=False, first_name="Admin"),
            chat_instance="ci_1",
            data=data,
            message=msg,
        ),
    )


@pytest.fixture
async def db_setup():
    """Fresh in-memory async SQLite DB + transactional session factory per test."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )

    @asynccontextmanager
    async def _session_ctx() -> AsyncGenerator[AsyncSession, None]:
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    try:
        yield _session_ctx
    finally:
        await engine.dispose()


@pytest.fixture
def configured_settings(monkeypatch: pytest.MonkeyPatch) -> bytes:
    fernet_key = Fernet.generate_key()
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", TEST_BOT_TOKEN)
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", fernet_key.decode("ascii"))
    monkeypatch.setattr(settings, "DRY_RUN", True)
    return fernet_key


def _make_oauth_account(
    *,
    acc_id: int = 1,
    email: str = "buyer1@outlook.com",
    password: str = "SecretPass!99",
    refresh_token: str = "M.C501_REFRESH_TOKEN",
    client_id: str = "9e5f94bc-e8a4-4e73-b8be-63364c29d753",
    proxy_url: str = "socks5://u:p@10.0.0.1:1080",
    balance_usd: float = 200.0,
    funding_rate: float = 0.85,
    gifts_sent_24h: int = 0,
    gifts_sent_14d: int = 0,
    status: str = MSAccountStatus.active.value,
    fernet_key: bytes,
) -> MSAccount:
    parsed = parse_account_line(
        f"{email}|{password}|{refresh_token}|{client_id}|{proxy_url}|{balance_usd}|{funding_rate}"
    )
    enc_pw, enc_sec = encrypt_account_credentials(parsed, key=fernet_key)
    return MSAccount(
        id=acc_id,
        email=parsed.email,
        encrypted_password=enc_pw,
        encrypted_totp_secret=enc_sec,
        proxy_url=parsed.proxy_url or proxy_url,
        balance_usd=parsed.balance_usd,
        funding_rate=parsed.funding_rate or funding_rate,
        gifts_sent_24h=gifts_sent_24h,
        gifts_sent_14d=gifts_sent_14d,
        status=status,
    )


# ------------------------------------------------------------------ #
#  1. Account Parser & Encryption Round-Trip Tests                     #
# ------------------------------------------------------------------ #


def test_parse_outlook_oauth2_and_encryption_roundtrip(configured_settings: bytes):
    line = (
        "BuyerOne@Outlook.com|P@ss<word>&1|"
        "M.C501_BAY.0.U.-REFRESH_TOKEN_ABC|9e5f94bc-e8a4-4e73-b8be-63364c29d753"
    )
    parsed = parse_account_line(line)

    assert parsed.email == "buyerone@outlook.com"
    assert parsed.password == "P@ss<word>&1"
    assert parsed.credential_type == "outlook_oauth2"
    assert parsed.refresh_token == "M.C501_BAY.0.U.-REFRESH_TOKEN_ABC"
    assert parsed.client_id == "9e5f94bc-e8a4-4e73-b8be-63364c29d753"
    assert parsed.proxy_url is None

    enc_pw, enc_secret = encrypt_account_credentials(parsed, key=configured_settings)
    assert enc_pw != parsed.password
    assert enc_secret != parsed.refresh_token

    raw_secret_json = decrypt(enc_secret, configured_settings)
    decoded_json = json.loads(raw_secret_json)
    assert decoded_json == {
        "type": "outlook_oauth2",
        "refresh_token": "M.C501_BAY.0.U.-REFRESH_TOKEN_ABC",
        "client_id": "9e5f94bc-e8a4-4e73-b8be-63364c29d753",
    }

    fake_acc = MSAccount(
        email=parsed.email,
        encrypted_password=enc_pw,
        encrypted_totp_secret=enc_secret,
        proxy_url="socks5://u:p@1.2.3.4:1080",
        balance_usd=0.0,
        funding_rate=0.85,
    )
    assert decrypt_account_password(fake_acc, key=configured_settings) == "P@ss<word>&1"
    assert decrypt_account_secret(fake_acc, key=configured_settings) == decoded_json


def test_parse_totp_and_legacy_secret_compat(configured_settings: bytes):
    items = parse_bulk_accounts(
        "# comment line\n"
        "totp1@live.com|Pass123|JBSW Y3DP EHPK 3PXP\n"
        "totp2@live.com|Pass456|ABCDEF123456|http://u:p@1.1.1.1:8080|120.50|0.83\n"
    )
    assert len(items) == 2
    assert items[0].credential_type == "totp"
    assert items[0].totp_secret == "JBSWY3DPEHPK3PXP"
    assert items[1].proxy_url == "http://u:p@1.1.1.1:8080"
    assert items[1].balance_usd == pytest.approx(120.50)
    assert items[1].funding_rate == pytest.approx(0.83)

    # Legacy plain string stored by /add_acc still decodes cleanly
    legacy_enc = encrypt("LEGACYSECRET2FA", configured_settings)
    assert decode_secret_payload(decrypt(legacy_enc, configured_settings)) == {
        "type": "totp",
        "secret": "LEGACYSECRET2FA",
    }


async def test_import_accs_command_and_duplicate_checks(db_setup, configured_settings: bytes):
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    bulk_payload = (
        "/import_accs\n"
        "acc1@outlook.com|Pw1!|RT_1|CID_1|socks5://u:p@10.0.0.1:1080|300.00|0.84\n"
        "acc2@outlook.com|Pw2!|RT_2|CID_2|socks5://u:p@10.0.0.2:1080|150.00|0.86\n"
        "acc1@outlook.com|PwDup!|RT_3|CID_3|socks5://u:p@10.0.0.3:1080|50.00|0.85\n"
        "acc4@outlook.com|PwDupProxy!|RT_4|CID_4|socks5://u:p@10.0.0.2:1080|50.00|0.85\n"
    )
    await dp.feed_update(bot, make_message_update(bulk_payload, update_id=1))  # type: ignore[arg-type]

    reply = bot.sent_messages[-1]
    assert "Imported | تم استيراد: 2" in reply
    assert "Skipped/Errors | مرفوض/مكرر: 2" in reply

    async with db_setup() as session:
        rows = (await session.scalars(select(MSAccount).order_by(MSAccount.id.asc()))).all()
        assert len(rows) == 2
        assert rows[0].email == "acc1@outlook.com"
        assert rows[1].email == "acc2@outlook.com"
        assert decrypt_account_secret(rows[0]) == {
            "type": "outlook_oauth2",
            "refresh_token": "RT_1",
            "client_id": "CID_1",
        }

    # Test interactive FSM /import_accs + DB-level duplicate email rejection
    await dp.feed_update(bot, make_message_update("/import_accs", update_id=2))  # type: ignore[arg-type]
    assert "email|pass|refresh_token|client_id|proxy_url|balance_usd|funding_rate" in bot.sent_messages[-1]

    fsm_payload = (
        "acc1@outlook.com|PwDup!|RT_X|CID_X|socks5://u:p@10.0.0.9:1080|50|0.85\n"
        "acc5@live.com|Pw5!|TOTPSECRET55|http://u:p@10.0.0.5:8080|75.00|0.88\n"
    )
    await dp.feed_update(bot, make_message_update(fsm_payload, update_id=3))  # type: ignore[arg-type]
    fsm_reply = bot.sent_messages[-1]
    assert "Imported | تم استيراد: 1" in fsm_reply
    assert "Duplicate email" in fsm_reply

    async with db_setup() as session:
        res = await bulk_import_accounts(
            session,
            "missingproxy@outlook.com|Pw|RT|CID",
            key=configured_settings,
        )
        assert len(res.imported) == 0
        assert len(res.errors) == 1
        assert "Missing proxy_url" in res.errors[0].reason


# ------------------------------------------------------------------ #
#  2. Regex Extraction of Xbox Gift Codes & Login OTPs                 #
# ------------------------------------------------------------------ #


def test_extract_xbox_gift_code_from_html_and_text():
    sample_html = """
    <html><head><style>.btn { color: #107C10; }</style></head>
    <body>
      <h2>You received a digital gift from Microsoft Store</h2>
      <p>Game: <b>Elden Ring</b></p>
      <p>Redeem this code at microsoft.com/redeem:</p>
      <div class="code"><span>ab12c</span>-<span>de34f</span>-<span>gh56j</span>-<span>kl78m</span>-<span>np90q</span></div>
      <p>Example placeholder XXXXX-XXXXX-XXXXX-XXXXX-XXXXX should be ignored.</p>
    </body></html>
    """
    # Place actual code before placeholder (and verify inline <span> stripping works!)
    extracted = extract_xbox_gift_code_from_text(sample_html, is_html=True)
    assert extracted == "AB12C-DE34F-GH56J-KL78M-NP90Q"

    # Placeholder alone returns None
    assert extract_xbox_gift_code_from_text("Use format XXXXX-XXXXX-XXXXX-XXXXX-XXXXX") is None

    plain = "Thank you for gifting! Your 25-character Xbox code is: 9QWER-TYUIO-PASDF-GHJKL-ZXCVB."
    assert extract_xbox_gift_code_from_text(plain) == "9QWER-TYUIO-PASDF-GHJKL-ZXCVB"


def test_extract_security_otp_from_html_and_text():
    sample_html = """
    <html>
      <head><style>body { color: #123456; width: 600px; }</style></head>
      <body>
        <p>Microsoft account</p>
        <p>Use the following code to verify your sign-in:</p>
        <p style="font-size:24px;"><strong>7492031</strong></p>
        <p>© 2026 Microsoft Corporation</p>
      </body>
    </html>
    """
    assert extract_security_otp_from_text(sample_html, is_html=True) == "7492031"

    plain_4 = "Security code: 4829. Do not share this code with anyone."
    assert extract_security_otp_from_text(plain_4) == "4829"

    plain_8 = "Your single-use code is 19283746\nThanks, Microsoft account team"
    assert extract_security_otp_from_text(plain_8) == "19283746"

    # CSS colors / pixel widths must NOT leak as OTP
    noise_html = '<div style="color:#654321;width:1024px;">Hello world</div>'
    assert extract_security_otp_from_text(noise_html, is_html=True) is None


# ------------------------------------------------------------------ #
#  3. OutlookOAuthReader: DRY_RUN, OAuth2 + IMAP, and Graph Fallback   #
# ------------------------------------------------------------------ #


async def test_outlook_oauth_reader_dry_run(configured_settings: bytes):
    # Ensure DRY_RUN=True returns simulated code with zero network calls
    acc = _make_oauth_account(fernet_key=configured_settings)

    def _fail_transport(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("No network calls expected during DRY_RUN=True")

    reader = OutlookOAuthReader(
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(_fail_transport)),
        encryption_key=configured_settings,
    )
    code = await reader.fetch_latest_xbox_gift_code(acc, expected_game_title="Elden Ring")
    otp = await reader.fetch_latest_security_otp(acc)
    assert code == DRY_RUN_XBOX_GIFT_CODE == "DRYRN-FAKE1-KEY23-45678-9ABCD"
    assert otp == DRY_RUN_SECURITY_OTP


async def test_outlook_oauth_reader_imap_xoauth2(
    monkeypatch: pytest.MonkeyPatch, configured_settings: bytes
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    acc = _make_oauth_account(fernet_key=configured_settings)

    now_utc = datetime.now(tz=timezone.utc)
    gift_msg = EmailMessage()
    gift_msg["From"] = "Microsoft Store <microsoftstore@microsoft.com>"
    gift_msg["Subject"] = "You bought a digital gift: Halo Infinite"
    gift_msg["Date"] = (now_utc - timedelta(minutes=2)).strftime("%a, %d %b %Y %H:%M:%S +0000")
    gift_msg.set_content("Plain fallback")
    gift_msg.add_alternative(
        "<html><body><p>Your gift for Halo Infinite:</p>"
        "<b>Q1W2E-R3T4Y-U5I6O-P7A8S-D9F0G</b></body></html>",
        subtype="html",
    )

    otp_msg = EmailMessage()
    otp_msg["From"] = "Microsoft account team <account-security-noreply@accountprotection.microsoft.com>"
    otp_msg["Subject"] = "Your single-use code"
    otp_msg["Date"] = (now_utc - timedelta(minutes=1)).strftime("%a, %d %b %Y %H:%M:%S +0000")
    otp_msg.set_content("Your single-use code is: 593014")

    old_msg = EmailMessage()
    old_msg["From"] = "Microsoft Store <microsoftstore@microsoft.com>"
    old_msg["Subject"] = "Old gift: Halo Infinite"
    old_msg["Date"] = (now_utc - timedelta(minutes=45)).strftime("%a, %d %b %Y %H:%M:%S +0000")
    old_msg.set_content("OLD00-OLD00-OLD00-OLD00-OLD00")

    captured_auth: dict[str, Any] = {}

    class FakeIMAP:
        def authenticate(self, mechanism: str, auth_cb: Any) -> tuple[str, list[bytes]]:
            captured_auth["mechanism"] = mechanism
            captured_auth["raw_auth"] = auth_cb(b"").decode("utf-8")
            return "OK", [b"Authenticated"]

        def select(self, folder: str, readonly: bool = True) -> tuple[str, list[bytes]]:
            if folder == "INBOX":
                return "OK", [b"3"]
            return "NO", []

        def search(self, charset: Any, criteria: str) -> tuple[str, list[bytes]]:
            return "OK", [b"1 2 3"]

        def fetch(self, msg_id: bytes, parts: str) -> tuple[str, list[Any]]:
            mapping = {
                b"1": old_msg.as_bytes(),
                b"2": gift_msg.as_bytes(),
                b"3": otp_msg.as_bytes(),
            }
            return "OK", [(b"1 (RFC822)", mapping[msg_id])]

        def logout(self) -> tuple[str, list[bytes]]:
            return "BYE", []

    def _token_handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://login.microsoftonline.com/consumers/oauth2/v2.0/token"
        body = request.content.decode("utf-8")
        assert "grant_type=refresh_token" in body
        assert "IMAP.AccessAsUser.All" in body
        return httpx.Response(
            200,
            json={"access_token": "FRESH_IMAP_TOKEN", "scope": "IMAP.AccessAsUser.All"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_token_handler)) as http:
        reader = OutlookOAuthReader(
            http_client=http,
            imap_factory=lambda _h, _p: FakeIMAP(),
            encryption_key=configured_settings,
        )
        code = await reader.fetch_latest_xbox_gift_code(
            acc, expected_game_title="Halo Infinite"
        )
        otp = await reader.fetch_latest_security_otp(acc)
        wrong_game_code = await reader.fetch_latest_xbox_gift_code(
            acc, expected_game_title="Forza Horizon 5"
        )

    assert captured_auth["mechanism"] == "XOAUTH2"
    assert "user=buyer1@outlook.com\x01auth=Bearer FRESH_IMAP_TOKEN\x01\x01" == captured_auth["raw_auth"]
    assert code == "Q1W2E-R3T4Y-U5I6O-P7A8S-D9F0G"
    assert otp == "593014"
    assert wrong_game_code is None


async def test_outlook_oauth_reader_graph_fallback(
    monkeypatch: pytest.MonkeyPatch, configured_settings: bytes
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    acc = _make_oauth_account(fernet_key=configured_settings)
    now_iso = (datetime.now(tz=timezone.utc) - timedelta(minutes=3)).isoformat().replace("+00:00", "Z")

    def _broken_imap(_h: str, _p: int) -> Any:
        raise OSError("IMAP port blocked")

    def _handler(request: httpx.Request) -> httpx.Response:
        if "oauth2/v2.0/token" in str(request.url):
            body = request.content.decode("utf-8")
            if "Mail.Read" in body:
                return httpx.Response(200, json={"access_token": "GRAPH_TOKEN"})
            return httpx.Response(200, json={"access_token": "IMAP_TOKEN"})
        if "/v1.0/me/messages" in str(request.url):
            assert request.headers["Authorization"] == "Bearer GRAPH_TOKEN"
            return httpx.Response(
                200,
                json={
                    "value": [
                        {
                            "subject": "Digital Gift Code - Forza Horizon 5",
                            "from": {"emailAddress": {"address": "xbox@microsoft.com"}},
                            "receivedDateTime": now_iso,
                            "body": {
                                "contentType": "html",
                                "content": "<div>Redeem: <code>ZXCVB-12345-ASDFG-67890-QWERT</code></div>",
                            },
                            "bodyPreview": "Redeem code",
                        }
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
        reader = OutlookOAuthReader(
            http_client=http,
            imap_factory=_broken_imap,
            encryption_key=configured_settings,
        )
        code = await reader.fetch_latest_xbox_gift_code(
            acc, expected_game_title="Forza Horizon 5"
        )

    assert code == "ZXCVB-12345-ASDFG-67890-QWERT"


# ------------------------------------------------------------------ #
#  4. dispatch_assisted_order, complete_order_delivery & Idempotency   #
# ------------------------------------------------------------------ #


async def test_dispatch_assisted_order_selection_and_card(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()

    async with db_setup() as session:
        acc1 = _make_oauth_account(
            acc_id=1,
            email="busy@outlook.com",
            password="BusyPass<123>",
            proxy_url="socks5://u:p@10.0.0.1:1080",
            balance_usd=300.0,
            gifts_sent_24h=2,
            fernet_key=configured_settings,
        )
        acc2 = _make_oauth_account(
            acc_id=2,
            email="safest@outlook.com",
            password="SafePass&456!",
            proxy_url="socks5://u:p@10.0.0.2:1080",
            balance_usd=150.0,
            gifts_sent_24h=0,
            gifts_sent_14d=1,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH537BL",
            title="Cyberpunk & Phantom <US>",
            edition="Ultimate",
            us_list_price_usd=79.99,
            us_sale_price_usd=39.99,
            is_on_sale=True,
        )
        session.add_all([acc1, acc2, game])
        await session.flush()

        order = Order(
            invoice_id="INV-1001",
            unique_code="UC-1001",
            digiseller_product_id=555001,
            xbox_product_id="9NBLGGH537BL",
            sell_price_usd=49.99,
            status=OrderStatus.new.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

        assigned_id = await dispatch_assisted_order(session, order_id, bot)
        assert assigned_id == acc2.id

        refreshed = await session.get(Order, order_id)
        assert refreshed is not None
        assert refreshed.assigned_ms_account_id == acc2.id
        assert refreshed.status == OrderStatus.processing.value

    assert len(bot.sent_payloads) == 1
    payload = bot.sent_payloads[0]
    assert payload["chat_id"] == ADMIN_ID
    assert payload["parse_mode"] == "HTML"

    card = payload["text"]
    assert f"#{order_id}" in card
    assert "INV-1001" in card
    assert "Cyberpunk &amp; Phantom &lt;US&gt;" in card
    assert "$39.99" in card
    assert "https://www.xbox.com/en-US/games/store/-/9NBLGGH537BL" in card
    assert "<code>safest@outlook.com</code>" in card
    assert "<code>SafePass&amp;456!</code>" in card
    assert "$150.00" in card
    assert "gifts_24h/14d: 0/1" in card
    assert "Send gift to this account's OWN email to prevent account linking." in card

    markup: InlineKeyboardMarkup = payload["reply_markup"]
    flat_buttons = [btn for row in markup.inline_keyboard for btn in row]
    assert flat_buttons[0].text == "🎮 فتح صفحة اللعبة على Xbox US"
    assert flat_buttons[0].url == "https://www.xbox.com/en-US/games/store/-/9NBLGGH537BL"
    assert flat_buttons[1].text == "🧾 فتح Order History لنسخ الكود"
    assert flat_buttons[1].url == "https://account.microsoft.com/billing/orders"
    cb_data = [btn.callback_data for btn in flat_buttons if btn.callback_data is not None]
    assert cb_data == [
        f"manual_code:{order_id}",
        f"switch_acc:{order_id}",
        f"manual_done:{order_id}",
        f"send_family_offer:{order_id}",
        f"pull_code:{order_id}",
        f"get_otp:{acc2.id}",
        f"order_chat:{order.invoice_id}",
    ]
    assert any(
        btn.text == "👨👩👧 إرسال عرض Family للعميل"
        and btn.callback_data == f"send_family_offer:{order_id}"
        for btn in flat_buttons
    )
    assert "اشترِ الهدية لإيميل نفس الحساب" in card
    assert "Order History" in card

    # PANIC_STOP blocks dispatch for a new order; delivered/refunded orders are skipped
    async with db_setup() as session:
        session.add(SystemSetting(key="PANIC_STOP", value="true"))
        delivered_order = Order(
            invoice_id="INV-1002",
            unique_code="UC-1002",
            digiseller_product_id=555001,
            xbox_product_id="9NBLGGH537BL",
            sell_price_usd=49.99,
            status=OrderStatus.delivered.value,
        )
        new_order = Order(
            invoice_id="INV-1003",
            unique_code="UC-1003",
            digiseller_product_id=555001,
            xbox_product_id="9NBLGGH537BL",
            sell_price_usd=49.99,
            status=OrderStatus.new.value,
        )
        session.add_all([delivered_order, new_order])
        await session.flush()

        assert await dispatch_assisted_order(session, delivered_order.id, bot) is None
        assert await dispatch_assisted_order(session, new_order.id, bot) is None


async def test_complete_order_delivery_idempotency_and_digiseller_chat(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()

    async with db_setup() as session:
        acc = _make_oauth_account(
            acc_id=1,
            email="fulfill@outlook.com",
            proxy_url="socks5://u:p@10.0.0.10:1080",
            balance_usd=100.00,
            gifts_sent_24h=1,
            gifts_sent_14d=4,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH00001",
            title="Elden Ring",
            us_list_price_usd=59.99,
            us_sale_price_usd=29.99,
            is_on_sale=True,
        )
        session.add_all([acc, game])
        await session.flush()

        order = Order(
            invoice_id="INV-DELIV-1",
            unique_code="UC-DELIV-1",
            digiseller_product_id=777001,
            xbox_product_id="9NBLGGH00001",
            sell_price_usd=38.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        session.add(
            SteamBonusKey(
                key_value="STEAM-AVAIL-00001",
                is_used=False,
            )
        )
        session.add(order)
        await session.flush()
        order_id = order.id
        acc_id = acc.id

    # Invalid key rejected before mutating anything
    async with db_setup() as session:
        with pytest.raises(ValueError, match="Invalid Xbox key format"):
            await complete_order_delivery(session, order_id, "BAD-KEY", digiseller, bot)

    # First delivery succeeds (unused Steam key in DB must NOT trigger any Steam bonus mention)
    async with db_setup() as session:
        delivered1 = await complete_order_delivery(
            session,
            order_id,
            "abc12-def34-ghi56-jkl78-mno90",
            digiseller,
            bot,
        )
        assert delivered1 is True

    digiseller.reply_to_chat.assert_awaited_once()
    call_invoice, call_message = digiseller.reply_to_chat.await_args.args
    assert call_invoice == "INV-DELIV-1"
    assert "ABC12-DEF34-GHI56-JKL78-MNO90" in call_message
    assert "https://redeem.microsoft.com" in call_message
    assert "честный отзыв" in call_message and "honest review" in call_message
    assert "положительный отзыв" not in call_message.lower()
    assert "positive review" not in call_message.lower()
    assert "Steam" not in call_message
    assert "Подарок к заказу" not in call_message
    assert "/bonus" not in call_message

    assert len(bot.sent_messages) == 1
    assert "ABC12-DEF34-GHI56-JKL78-MNO90" in bot.sent_messages[0]
    deliv_markup = bot.sent_payloads[-1]["reply_markup"]
    assert deliv_markup is not None
    assert deliv_markup.inline_keyboard[0][0].callback_data == "order_chat:INV-DELIV-1"
    assert deliv_markup.inline_keyboard[0][0].text == "💬 رسالة للعميل في الشات"

    # Second call is strictly idempotent: no double deduction, no double chat, no double increment
    async with db_setup() as session:
        delivered2 = await complete_order_delivery(
            session,
            order_id,
            "ABC12-DEF34-GHI56-JKL78-MNO90",
            digiseller,
            bot,
        )
        assert delivered2 is False

    digiseller.reply_to_chat.assert_awaited_once()
    assert len(bot.sent_messages) == 1

    async with db_setup() as session:
        db_order = await session.get(Order, order_id)
        db_acc = await session.get(MSAccount, acc_id)
        assert db_order is not None
        assert db_order.status == OrderStatus.delivered.value
        assert db_order.delivered_xbox_key == "ABC12-DEF34-GHI56-JKL78-MNO90"

        assert db_acc is not None
        assert db_acc.balance_usd == pytest.approx(70.01)  # 100.00 - 29.99 once
        assert db_acc.gifts_sent_24h == 2
        assert db_acc.gifts_sent_14d == 5
        assert db_acc.last_gift_at is not None


async def test_complete_order_delivery_omits_steam_bonus_when_stock_is_zero(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()

    async with db_setup() as session:
        acc = _make_oauth_account(
            acc_id=10,
            email="nosteam@outlook.com",
            proxy_url="socks5://u:p@10.0.0.15:1080",
            balance_usd=100.00,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH00099",
            title="Halo Infinite",
            us_list_price_usd=59.99,
            us_sale_price_usd=19.99,
            is_on_sale=True,
        )
        # Only already-used Steam keys in stock (available unused count == 0)
        used_steam = SteamBonusKey(
            key_value="STEAM-USED-99999",
            is_used=True,
        )
        session.add_all([acc, game, used_steam])
        await session.flush()

        order = Order(
            invoice_id="INV-NOSTEAM-1",
            unique_code="UC-NOSTEAM-1",
            digiseller_product_id=777099,
            xbox_product_id="9NBLGGH00099",
            sell_price_usd=29.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

    async with db_setup() as session:
        delivered = await complete_order_delivery(
            session,
            order_id,
            "ZZZZZ-YYYYY-XXXXX-WWWWW-VVVVV",
            digiseller,
            bot,
        )
        assert delivered is True

    digiseller.reply_to_chat.assert_awaited_once()
    call_invoice, call_message = digiseller.reply_to_chat.await_args.args
    assert call_invoice == "INV-NOSTEAM-1"
    assert "ZZZZZ-YYYYY-XXXXX-WWWWW-VVVVV" in call_message
    assert "честный отзыв" in call_message
    assert "honest review" in call_message
    assert "положительный отзыв" not in call_message.lower()
    assert "positive review" not in call_message.lower()
    assert "Steam" not in call_message
    assert "Бонус" not in call_message
    assert "Bonus" not in call_message
    assert "/bonus" not in call_message
    assert "honest review invite posted" in bot.sent_messages[-1]


# ------------------------------------------------------------------ #
#  5. Fulfillment Inline Callbacks: switch_acc, pull_code, manual, OTP #
# ------------------------------------------------------------------ #


async def test_switch_acc_excludes_current_account_and_refreshes_card(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()

    async with db_setup() as session:
        acc1 = _make_oauth_account(
            acc_id=1,
            email="first@outlook.com",
            password="FirstPass1!",
            proxy_url="socks5://u:p@10.0.0.21:1080",
            balance_usd=200.0,
            gifts_sent_24h=0,
            fernet_key=configured_settings,
        )
        acc2 = _make_oauth_account(
            acc_id=2,
            email="second@outlook.com",
            password="SecondPass2!",
            proxy_url="socks5://u:p@10.0.0.22:1080",
            balance_usd=250.0,
            gifts_sent_24h=1,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH00002",
            title="Forza Motorsport",
            us_list_price_usd=69.99,
            is_on_sale=False,
        )
        session.add_all([acc1, acc2, game])
        await session.flush()

        order = Order(
            invoice_id="INV-SW-1",
            unique_code="UC-SW-1",
            digiseller_product_id=888001,
            xbox_product_id="9NBLGGH00002",
            sell_price_usd=79.99,
            assigned_ms_account_id=acc1.id,
            status=OrderStatus.processing.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"switch_acc:{order_id}", update_id=10))  # type: ignore[arg-type]

    async with db_setup() as session:
        updated_order = await session.get(Order, order_id)
        assert updated_order is not None
        assert updated_order.assigned_ms_account_id == 2

    assert len(bot.edited_messages) == 1
    edited = bot.edited_messages[0]
    assert edited["parse_mode"] == "HTML"
    assert "<code>second@outlook.com</code>" in edited["text"]
    assert "<code>SecondPass2!</code>" in edited["text"]
    cb_data = [
        btn.callback_data
        for row in edited["reply_markup"].inline_keyboard
        for btn in row
        if btn.callback_data is not None
    ]
    assert "get_otp:2" in cb_data


async def test_fulfillment_router_pull_code_manual_code_and_get_otp(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()

    async with db_setup() as session:
        acc = _make_oauth_account(
            acc_id=1,
            email="puller@outlook.com",
            proxy_url="socks5://u:p@10.0.0.31:1080",
            balance_usd=120.0,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH00003",
            title="Starfield",
            us_list_price_usd=49.99,
            is_on_sale=False,
        )
        session.add_all([acc, game])
        await session.flush()

        order_pull = Order(
            invoice_id="INV-PULL-1",
            unique_code="UC-PULL-1",
            digiseller_product_id=999001,
            xbox_product_id="9NBLGGH00003",
            sell_price_usd=59.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        order_manual = Order(
            invoice_id="INV-MAN-1",
            unique_code="UC-MAN-1",
            digiseller_product_id=999001,
            xbox_product_id="9NBLGGH00003",
            sell_price_usd=59.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        session.add_all([order_pull, order_manual])
        await session.flush()
        pull_id = order_pull.id
        manual_id = order_manual.id

    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=digiseller,
        enable_scheduler=False,
    )

    # 1. get_otp:{account_id} (DRY_RUN=True)
    await dp.feed_update(bot, make_callback_update("get_otp:1", update_id=20))  # type: ignore[arg-type]
    assert DRY_RUN_SECURITY_OTP in bot.sent_messages[-1]

    # 2. pull_code:{order_id} (DRY_RUN=True -> captures DRYRN-FAKE1-KEY23-45678-9ABCD)
    await dp.feed_update(bot, make_callback_update(f"pull_code:{pull_id}", update_id=21))  # type: ignore[arg-type]
    async with db_setup() as session:
        o_pull = await session.get(Order, pull_id)
        assert o_pull is not None
        assert o_pull.status == OrderStatus.delivered.value
        assert o_pull.delivered_xbox_key == DRY_RUN_XBOX_GIFT_CODE

    # 3. manual_code:{order_id} FSM validation + delivery
    await dp.feed_update(bot, make_callback_update(f"manual_code:{manual_id}", update_id=22))  # type: ignore[arg-type]
    assert "25-character Xbox gift code" in bot.sent_messages[-1]

    # Malformed input keeps FSM active and asks again
    await dp.feed_update(bot, make_message_update("TOO-SHORT", update_id=23))  # type: ignore[arg-type]
    assert "Invalid Xbox key format" in bot.sent_messages[-1]

    # Valid input delivers order and updates MSAccount balance/quotas
    await dp.feed_update(
        bot,
        make_message_update("11111-22222-33333-44444-55555", update_id=24),  # type: ignore[arg-type]
    )
    async with db_setup() as session:
        o_man = await session.get(Order, manual_id)
        db_acc = await session.get(MSAccount, 1)
        assert o_man is not None
        assert o_man.status == OrderStatus.delivered.value
        assert o_man.delivered_xbox_key == "11111-22222-33333-44444-55555"
        assert db_acc is not None
        assert db_acc.balance_usd == pytest.approx(20.02)  # 120 - 49.99 - 49.99
        assert db_acc.gifts_sent_24h == 2
        assert db_acc.gifts_sent_14d == 2

    assert digiseller.reply_to_chat.await_count == 2


async def test_poll_and_deliver_retries_until_code_arrives(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()

    async with db_setup() as session:
        acc = _make_oauth_account(
            acc_id=1,
            email="poller@outlook.com",
            proxy_url="socks5://u:p@10.0.0.41:1080",
            balance_usd=100.0,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NBLGGH00004",
            title="Diablo IV",
            us_list_price_usd=40.0,
            is_on_sale=False,
        )
        session.add_all([acc, game])
        await session.flush()

        order = Order(
            invoice_id="INV-RETRY-1",
            unique_code="UC-RETRY-1",
            digiseller_product_id=12345,
            xbox_product_id="9NBLGGH00004",
            sell_price_usd=49.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

    mock_reader = MagicMock(spec=OutlookOAuthReader)
    mock_reader.fetch_latest_xbox_gift_code = AsyncMock(
        side_effect=[None, None, "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE"]
    )
    sleep_mock = AsyncMock()

    captured = await poll_and_deliver_xbox_code(
        order_id,
        session_factory=db_setup,
        bot=bot,
        digiseller_client=digiseller,
        outlook_reader=mock_reader,
        timeout_seconds=30.0,
        poll_interval_seconds=10.0,
        sleep_fn=sleep_mock,
    )
    assert captured == "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE"
    assert mock_reader.fetch_latest_xbox_gift_code.await_count == 3
    assert sleep_mock.await_count == 2

    async with db_setup() as session:
        o = await session.get(Order, order_id)
        assert o is not None
        assert o.status == OrderStatus.delivered.value
        assert o.delivered_xbox_key == "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE"

    # Also verify cb_pull_code handles timeout cleanly when nothing arrives
    async with db_setup() as session:
        order2 = Order(
            invoice_id="INV-TIMEOUT-1",
            unique_code="UC-TIMEOUT-1",
            digiseller_product_id=12345,
            xbox_product_id="9NBLGGH00004",
            sell_price_usd=49.99,
            assigned_ms_account_id=1,
            status=OrderStatus.processing.value,
        )
        session.add(order2)
        await session.flush()
        order2_id = order2.id

    timeout_reader = MagicMock(spec=OutlookOAuthReader)
    timeout_reader.fetch_latest_xbox_gift_code = AsyncMock(return_value=None)
    cb = make_callback_update(f"pull_code:{order2_id}", update_id=99).callback_query
    assert cb is not None
    await cb_pull_code(
        cb,
        bot=bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        outlook_reader=timeout_reader,
        timeout_seconds=0.0,
        poll_interval_seconds=0.0,
        sleep_fn=AsyncMock(),
    )
    assert "No Xbox gift code arrived in Outlook" in bot.sent_messages[-1]


# ------------------------------------------------------------------ #
#  6. Manual / Old MS Accounts (No 2FA/OAuth & Direct Proxy)          #
# ------------------------------------------------------------------ #


def _make_manual_account(
    *,
    acc_id: int = 10,
    email: str = "old.manual@hotmail.com",
    password: str = "OldPass#123",
    balance_usd: float = 150.0,
    funding_rate: float = 0.85,
    fernet_key: bytes,
) -> MSAccount:
    return MSAccount(
        id=acc_id,
        email=email,
        encrypted_password=encrypt(password, fernet_key),
        encrypted_totp_secret=encrypt(encode_manual_secret(), fernet_key),
        proxy_url=make_direct_proxy_url(email),
        balance_usd=balance_usd,
        funding_rate=funding_rate,
        status=MSAccountStatus.active.value,
    )


def test_manual_secret_and_direct_proxy_helpers(configured_settings: bytes):
    acc = _make_manual_account(fernet_key=configured_settings)
    assert acc.proxy_url == "direct://old.manual@hotmail.com"
    assert is_direct_proxy_url(acc.proxy_url) is True
    assert is_direct_proxy_url("socks5://u:p@1.2.3.4:1080") is False
    assert decrypt_account_secret(acc, key=configured_settings) == {"type": "manual"}
    assert detect_account_auth_type(acc, key=configured_settings) == "manual"


async def test_manual_account_fulfillment_card_prioritizes_manual_entry_and_handles_outlook_buttons(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()

    async with db_setup() as session:
        manual_acc = _make_manual_account(
            acc_id=1,
            email="legacy.buyer@hotmail.com",
            password="LegacyPassword!1",
            balance_usd=200.0,
            fernet_key=configured_settings,
        )
        oauth_acc = _make_oauth_account(
            acc_id=2,
            email="modern.buyer@outlook.com",
            password="ModernPassword!2",
            balance_usd=200.0,
            gifts_sent_24h=1,
            fernet_key=configured_settings,
        )
        game = XboxGame(
            product_id="9NMANUAL0001",
            title="Hollow Knight",
            us_list_price_usd=14.99,
            is_on_sale=False,
        )
        session.add_all([manual_acc, oauth_acc, game])
        await session.flush()

        order = Order(
            invoice_id="INV-MANUAL-1",
            unique_code="UC-MANUAL-1",
            digiseller_product_id=444001,
            xbox_product_id="9NMANUAL0001",
            sell_price_usd=21.99,
            status=OrderStatus.new.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

        assigned_id = await dispatch_assisted_order(session, order_id, bot)
        assert assigned_id == manual_acc.id

    # Card hides pull_code & get_otp, highlighting manual_code & switch_acc
    assert len(bot.sent_payloads) == 1
    payload = bot.sent_payloads[0]
    card_text = payload["text"]
    assert "Auth Mode:</b> Manual" in card_text
    assert "Direct / Manual (بدون بروكسي)" in card_text

    markup: InlineKeyboardMarkup = payload["reply_markup"]
    flat_buttons = [btn for row in markup.inline_keyboard for btn in row]
    assert flat_buttons[0].url == "https://www.xbox.com/en-US/games/store/-/9NMANUAL0001"
    assert flat_buttons[1].url == "https://account.microsoft.com/billing/orders"
    cb_data = [btn.callback_data for btn in flat_buttons if btn.callback_data is not None]
    assert cb_data == [
        f"manual_code:{order_id}",
        f"switch_acc:{order_id}",
        f"manual_done:{order_id}",
        f"send_family_offer:{order_id}",
        f"order_chat:{order.invoice_id}",
    ]
    assert all(not c.startswith("pull_code:") for c in cb_data)
    assert all(not c.startswith("get_otp:") for c in cb_data)

    # Even if an old/stale pull_code or get_otp callback arrives for a manual account,
    # it responds gracefully without throwing an OAuth error
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=digiseller,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"pull_code:{order_id}", update_id=50))  # type: ignore[arg-type]
    assert "Manual account" in bot.sent_messages[-1]
    assert "إدخال الكود يدوياً" in bot.sent_messages[-1]

    await dp.feed_update(bot, make_callback_update(f"get_otp:{manual_acc.id}", update_id=51))  # type: ignore[arg-type]
    assert "Manual" in bot.sent_messages[-1]

    # Switching from manual -> OAuth2 restores the secondary Outlook OAuth buttons after primary buttons
    await dp.feed_update(bot, make_callback_update(f"switch_acc:{order_id}", update_id=52))  # type: ignore[arg-type]
    assert len(bot.edited_messages) == 1
    switched_cbs = [
        btn.callback_data
        for row in bot.edited_messages[0]["reply_markup"].inline_keyboard
        for btn in row
        if btn.callback_data is not None
    ]
    assert switched_cbs == [
        f"manual_code:{order_id}",
        f"switch_acc:{order_id}",
        f"manual_done:{order_id}",
        f"send_family_offer:{order_id}",
        f"pull_code:{order_id}",
        f"get_otp:{oauth_acc.id}",
        f"order_chat:{order.invoice_id}",
    ]

    # Switching back to manual hides OAuth buttons again
    await dp.feed_update(bot, make_callback_update(f"switch_acc:{order_id}", update_id=53))  # type: ignore[arg-type]
    assert len(bot.edited_messages) == 2
    switched_back_cbs = [
        btn.callback_data
        for row in bot.edited_messages[1]["reply_markup"].inline_keyboard
        for btn in row
        if btn.callback_data is not None
    ]
    assert switched_back_cbs == [
        f"manual_code:{order_id}",
        f"switch_acc:{order_id}",
        f"manual_done:{order_id}",
        f"send_family_offer:{order_id}",
        f"order_chat:{order.invoice_id}",
    ]

    # Complete delivery via manual_code FSM for the manual account
    await dp.feed_update(bot, make_callback_update(f"manual_code:{order_id}", update_id=54))  # type: ignore[arg-type]
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("MMMMM-NNNNN-PPPPP-QQQQQ-RRRRR", update_id=55),
    )
    async with db_setup() as session:
        done_order = await session.get(Order, order_id)
        done_acc = await session.get(MSAccount, manual_acc.id)
        assert done_order is not None
        assert done_order.status == OrderStatus.delivered.value
        assert done_order.delivered_xbox_key == "MMMMM-NNNNN-PPPPP-QQQQQ-RRRRR"
        assert done_acc is not None
        assert done_acc.balance_usd == pytest.approx(185.01)
        assert done_acc.gifts_sent_24h == 1


async def test_complete_order_delivery_auto_retires_account_below_one_dollar(
    db_setup, configured_settings
):
    from src.core.crypto import encrypt
    from src.db.models import MSAccountStatus
    from src.modules.digiseller_client.client import DigisellerClient
    from src.modules.ms_gifter_worker.assisted_fulfillment import complete_order_delivery

    fernet_key = configured_settings
    bot = RecordingBot()

    async with db_setup() as session:
        acc = MSAccount(
            email="drainme@outlook.com",
            encrypted_password=encrypt("DrainPass!1", key=fernet_key),
            encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
            proxy_url="direct://drainme@outlook.com",
            balance_usd=20.49,
            funding_rate=0.80,
            status=MSAccountStatus.active.value,
        )
        session.add(acc)
        await session.flush()

        game = XboxGame(
            product_id="9NDRAIN00001",
            title="Drain Balance Game",
            edition="Standard",
            us_list_price_usd=19.99,
            us_sale_price_usd=19.99,
            is_on_sale=True,
        )
        session.add(game)
        order = Order(
            invoice_id="INV-RETIRE-01",
            unique_code="UC-RETIRE-01",
            digiseller_product_id=8801,
            xbox_product_id="9NDRAIN00001",
            sell_price_usd=24.00,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.new.value,
        )
        session.add(order)
        await session.flush()
        acc_id = acc.id
        order_id = order.id
        await session.commit()

    async with db_setup() as session:
        ok = await complete_order_delivery(
            session=session,
            order_id=order_id,
            xbox_key="AAAAA-BBBBB-CCCCC-DDDDD-EEEEE",
            digiseller_client=MagicMock(spec=DigisellerClient),
            bot=bot,  # type: ignore[arg-type]
            chat_id=ADMIN_ID,
        )
        await session.commit()
    assert ok is True

    async with db_setup() as session:
        retired_acc = await session.get(MSAccount, acc_id)
        done_order = await session.get(Order, order_id)
        assert retired_acc is not None
        assert retired_acc.balance_usd == pytest.approx(0.50)
        assert retired_acc.status == MSAccountStatus.disabled.value
        assert retired_acc.notes == "retired_zeroed"
        assert done_order is not None
        assert done_order.status == OrderStatus.delivered.value

    assert "Auto-Retired" in bot.sent_messages[-1]
    assert "retired_zeroed" in bot.sent_messages[-1]


async def test_complete_order_delivery_stocked_lot_decrement_and_exhausted_notice(
    db_setup, configured_settings
):
    from src.core.crypto import encrypt
    from src.db.models import DigisellerListing, InventoryLot, MSAccountStatus
    from src.modules.digiseller_client.client import DigisellerClient
    from src.modules.ms_gifter_worker.assisted_fulfillment import complete_order_delivery

    fernet_key = configured_settings
    bot = RecordingBot()
    digiseller = MagicMock(spec=DigisellerClient)
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    async with db_setup() as session:
        acc = MSAccount(
            email="untouched@outlook.com",
            encrypted_password=encrypt("Pass!1", key=fernet_key),
            encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
            proxy_url="direct://untouched@outlook.com",
            balance_usd=100.00,
            funding_rate=0.85,
            gifts_sent_24h=0,
            status=MSAccountStatus.active.value,
        )
        game = XboxGame(
            product_id="9NSTOCKLOT01",
            title="Stocked Lot Game",
            edition="Standard",
            us_list_price_usd=59.99,
            us_sale_price_usd=29.99,
            is_on_sale=True,
        )
        session.add_all([acc, game])
        await session.flush()

        lot = InventoryLot(
            xbox_product_id="9NSTOCKLOT01",
            digiseller_product_id=777001,
            supplier_channel="manual_stock",
            quantity_total=2,
            quantity_remaining=2,
            unit_cost_usd=24.00,
        )
        session.add(lot)
        await session.flush()

        listing = DigisellerListing(
            digiseller_product_id=777001,
            xbox_product_id="9NSTOCKLOT01",
            current_price_usd=34.99,
            is_active=True,
            fulfillment_mode="stocked",
            cost_basis_usd=24.00,
            inventory_lot_id=lot.id,
        )
        session.add(listing)

        o1 = Order(
            invoice_id="INV-STK-1",
            unique_code="UC-STK-1",
            digiseller_product_id=777001,
            xbox_product_id="9NSTOCKLOT01",
            sell_price_usd=34.99,
            assigned_ms_account_id=None,
            status=OrderStatus.new.value,
        )
        o2 = Order(
            invoice_id="INV-STK-2",
            unique_code="UC-STK-2",
            digiseller_product_id=777001,
            xbox_product_id="9NSTOCKLOT01",
            sell_price_usd=34.99,
            assigned_ms_account_id=None,
            status=OrderStatus.new.value,
        )
        o3 = Order(
            invoice_id="INV-STK-3",
            unique_code="UC-STK-3",
            digiseller_product_id=777001,
            xbox_product_id="9NSTOCKLOT01",
            sell_price_usd=34.99,
            assigned_ms_account_id=None,
            status=OrderStatus.new.value,
        )
        session.add_all([o1, o2, o3])
        await session.flush()
        acc_id, lot_id = acc.id, lot.id
        o1_id, o2_id, o3_id = o1.id, o2.id, o3.id
        await session.commit()

    # 1. First stocked order: 2 -> 1 remaining, MSAccount untouched, no exhausted notice
    async with db_setup() as session:
        ok1 = await complete_order_delivery(
            session,
            o1_id,
            "AAAAA-BBBBB-CCCCC-DDDDD-11111",
            digiseller,
            bot,  # type: ignore[arg-type]
            chat_id=ADMIN_ID,
        )
        await session.commit()
    assert ok1 is True

    async with db_setup() as session:
        lot_after_1 = await session.get(InventoryLot, lot_id)
        acc_after_1 = await session.get(MSAccount, acc_id)
        assert lot_after_1 is not None and lot_after_1.quantity_remaining == 1
        assert acc_after_1 is not None and acc_after_1.balance_usd == pytest.approx(100.00)
        assert acc_after_1.gifts_sent_24h == 0

    msg1 = bot.sent_messages[-1]
    assert "Pre-purchased Stock" in msg1
    assert "Remaining: 1/2" in msg1
    assert "Lot Exhausted" not in msg1

    # 2. Second stocked order: 1 -> 0 remaining, triggers clear lot-exhausted notice!
    async with db_setup() as session:
        ok2 = await complete_order_delivery(
            session,
            o2_id,
            "AAAAA-BBBBB-CCCCC-DDDDD-22222",
            digiseller,
            bot,  # type: ignore[arg-type]
            chat_id=ADMIN_ID,
        )
        await session.commit()
    assert ok2 is True

    async with db_setup() as session:
        lot_after_2 = await session.get(InventoryLot, lot_id)
        acc_after_2 = await session.get(MSAccount, acc_id)
        assert lot_after_2 is not None and lot_after_2.quantity_remaining == 0
        assert acc_after_2 is not None and acc_after_2.balance_usd == pytest.approx(100.00)

    msg2 = bot.sent_messages[-1]
    assert "Remaining: 0/2" in msg2
    assert "Lot Exhausted" in msg2
    assert "/set_stock 777001 on_demand" in msg2

    # 3. Third order when already 0 clamps safely at 0 (never negative)
    async with db_setup() as session:
        ok3 = await complete_order_delivery(
            session,
            o3_id,
            "AAAAA-BBBBB-CCCCC-DDDDD-33333",
            digiseller,
            bot,  # type: ignore[arg-type]
            chat_id=ADMIN_ID,
        )
        await session.commit()
    assert ok3 is True
    async with db_setup() as session:
        lot_after_3 = await session.get(InventoryLot, lot_id)
        assert lot_after_3 is not None and lot_after_3.quantity_remaining == 0


async def test_fulfillment_card_unique_code_badges_and_delivery_confirmation(
    db_setup, configured_settings: bytes
):
    fernet_key = configured_settings
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock(return_value=None)
    digiseller.confirm_unique_code_delivery = AsyncMock(side_effect=[True, False])

    async with db_setup() as session:
        acc = _make_manual_account(
            acc_id=1,
            email="ucverify@hotmail.com",
            password="UcPassword!1",
            balance_usd=200.0,
            fernet_key=fernet_key,
        )
        game = XboxGame(
            product_id="9NUCVERIFY01",
            title="Forza Horizon 5",
            us_list_price_usd=29.99,
            is_on_sale=False,
        )
        session.add_all([acc, game])
        await session.flush()

        o_verified = Order(
            invoice_id="INV-UC-1",
            unique_code="A1B2C3D4E5F60718",
            digiseller_product_id=444010,
            xbox_product_id="9NUCVERIFY01",
            sell_price_usd=39.99,
            status=OrderStatus.new.value,
        )
        o_placeholder = Order(
            invoice_id="INV-UC-2",
            unique_code="INV-9988002",
            digiseller_product_id=444010,
            xbox_product_id="9NUCVERIFY01",
            sell_price_usd=39.99,
            status=OrderStatus.new.value,
        )
        o_fail_confirm = Order(
            invoice_id="INV-UC-3",
            unique_code="CAFEBABE12345678",
            digiseller_product_id=444010,
            xbox_product_id="9NUCVERIFY01",
            sell_price_usd=39.99,
            assigned_ms_account_id=acc.id,
            status=OrderStatus.processing.value,
        )
        session.add_all([o_verified, o_placeholder, o_fail_confirm])
        await session.flush()

        await dispatch_assisted_order(session, o_verified.id, bot)
        await dispatch_assisted_order(session, o_placeholder.id, bot)
        o_ver_id, o_ph_id, o_fail_id = o_verified.id, o_placeholder.id, o_fail_confirm.id

    assert "🔐 Unique Code: VERIFIED (A1B2...0718)" in bot.sent_payloads[0]["text"]
    assert (
        "⚠️ Unique Code: NOT CAPTURED YET (wait for auto-redirect or ask buyer in chat before releasing key)"
        in bot.sent_payloads[1]["text"]
    )

    # 1. Real 16-char hex code confirms delivery on Digiseller
    async with db_setup() as session:
        assert (
            await complete_order_delivery(
                session, o_ver_id, "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE", digiseller, bot
            )
            is True
        )
    digiseller.confirm_unique_code_delivery.assert_awaited_once_with("A1B2C3D4E5F60718")
    assert "✅ Digiseller Delivery Confirmed" in bot.sent_messages[-1]

    # 2. Placeholder unique_code skips confirm_unique_code_delivery
    async with db_setup() as session:
        assert (
            await complete_order_delivery(
                session, o_ph_id, "BBBBB-CCCCC-DDDDD-EEEEE-FFFFF", digiseller, bot
            )
            is True
        )
    assert digiseller.confirm_unique_code_delivery.await_count == 1
    assert "Placeholder only" in bot.sent_messages[-1]

    # 3. Failed confirm_unique_code_delivery is non-fatal and surfaces exact error message
    digiseller.last_confirm_error = "HTTP 400 - Invalid unique_code state"
    async with db_setup() as session:
        assert (
            await complete_order_delivery(
                session, o_fail_id, "CCCCC-DDDDD-EEEEE-FFFFF-GGGGG", digiseller, bot
            )
            is True
        )
    assert digiseller.confirm_unique_code_delivery.await_count == 2
    assert "Confirmation failed" in bot.sent_messages[-1]
    assert "HTTP 400 - Invalid unique_code state" in bot.sent_messages[-1]


def test_format_digiseller_delivery_message_separated_en_ru_layout():
    msg = format_digiseller_delivery_message(
        "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE",
        game_title="Elden Ring",
    )
    en_idx = msg.index("🇬🇧 ENGLISH VERSION")
    div_idx = msg.index("━━━━━━━━━━━━━━━━━━━━")
    ru_idx = msg.index("🇷🇺 RUSSIAN VERSION")
    assert en_idx < div_idx < ru_idx
    assert "🎮 Game: Elden Ring" in msg[:div_idx]
    assert "🔑 Your 25-Digit Xbox US Key:\nAAAAA-BBBBB-CCCCC-DDDDD-EEEEE" in msg[:div_idx]
    assert "📌 How to Activate:" in msg[:div_idx]
    assert "⭐ Feedback:" in msg[:div_idx]
    assert "🎮 Игра: Elden Ring" in msg[ru_idx:]
    assert "🔑 Ваш цифровой ключ Xbox US (25 символов):\nAAAAA-BBBBB-CCCCC-DDDDD-EEEEE" in msg[ru_idx:]
    assert "📌 Инструкция по активации:" in msg[ru_idx:]
    assert "⭐ Отзыв:" in msg[ru_idx:]
    assert "honest review" in msg[:div_idx]
    assert "честный отзыв" in msg[ru_idx:]


async def test_manual_done_callback_completes_accounting_without_sending_chat(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    fernet_key = configured_settings
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock()
    digiseller.reply_to_order_chat = AsyncMock()
    digiseller.confirm_unique_code_delivery = AsyncMock(return_value=True)

    async with db_setup() as session:
        acc = _make_manual_account(
            acc_id=1,
            email="manualdone@hotmail.com",
            password="ManualPass!1",
            balance_usd=100.00,
            fernet_key=fernet_key,
        )
        acc.gifts_sent_24h = 1
        acc.gifts_sent_14d = 3
        game = XboxGame(
            product_id="9NMANUDONE01",
            title="Cyberpunk 2077",
            us_list_price_usd=59.99,
            us_sale_price_usd=29.99,
            is_on_sale=True,
        )
        session.add_all([acc, game])
        await session.flush()

        order_real = Order(
            invoice_id="INV-MD-1",
            unique_code="A1B2C3D4E5F60718",
            digiseller_product_id=777101,
            xbox_product_id="9NMANUDONE01",
            sell_price_usd=39.99,
            status=OrderStatus.new.value,
        )
        session.add(order_real)
        await session.flush()
        order_id = order_real.id
        acc_id = acc.id

        await dispatch_assisted_order(session, order_id, bot)

    # Fulfillment card must expose [✅ تم التسليم يدوياً (بدون إرسال رسالة)]
    card_markup: InlineKeyboardMarkup = bot.sent_payloads[0]["reply_markup"]
    card_buttons = [btn for row in card_markup.inline_keyboard for btn in row]
    assert any(
        btn.callback_data == f"manual_done:{order_id}"
        and "✅ تم التسليم يدوياً (بدون إرسال رسالة)" == btn.text
        for btn in card_buttons
    )

    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=digiseller,
        enable_scheduler=False,
    )

    # First click marks delivered, runs accounting, confirms unique_code, sends ZERO chat messages
    await dp.feed_update(bot, make_callback_update(f"manual_done:{order_id}", update_id=201))  # type: ignore[arg-type]

    digiseller.reply_to_chat.assert_not_awaited()
    digiseller.reply_to_order_chat.assert_not_awaited()
    digiseller.confirm_unique_code_delivery.assert_awaited_once_with("A1B2C3D4E5F60718")

    confirm_msg = bot.sent_messages[-1]
    assert f"Order #{order_id} Marked Delivered (Manual — No Chat Sent)" in confirm_msg
    assert "$70.01" in confirm_msg  # 100.00 - 29.99
    assert "gifts_24h/14d: 2/4" in confirm_msg
    assert "Digiseller Delivery Confirmed" in confirm_msg

    async with db_setup() as session:
        db_order = await session.get(Order, order_id)
        db_acc = await session.get(MSAccount, acc_id)
        audit_row = await session.get(SystemSetting, AUDIT_DELIVERIES_KEY)
        assert db_order is not None
        assert db_order.status == OrderStatus.delivered.value
        assert db_order.delivered_xbox_key == MANUAL_DELIVERED_IN_CHAT
        assert db_acc is not None
        assert db_acc.balance_usd == pytest.approx(70.01)
        assert db_acc.gifts_sent_24h == 2
        assert db_acc.gifts_sent_14d == 4
        assert db_acc.last_gift_at is not None
        assert audit_row is not None
        audit_entries = json.loads(audit_row.value)
        assert audit_entries[-1]["order_id"] == order_id
        assert audit_entries[-1]["delivery_mode"] == "complete_manual_order_without_chat"

    # Second click (and direct helper call) must be strictly idempotent
    await dp.feed_update(bot, make_callback_update(f"manual_done:{order_id}", update_id=202))  # type: ignore[arg-type]
    assert "already delivered; no duplicate changes made" in bot.sent_messages[-1]
    async with db_setup() as session:
        assert (
            await complete_manual_order_without_chat(
                session, order_id, digiseller, bot
            )
            is False
        )
        db_acc_after = await session.get(MSAccount, acc_id)
        assert db_acc_after is not None
        assert db_acc_after.balance_usd == pytest.approx(70.01)
        assert db_acc_after.gifts_sent_24h == 2
        assert db_acc_after.gifts_sent_14d == 4

    digiseller.reply_to_chat.assert_not_awaited()
    digiseller.confirm_unique_code_delivery.assert_awaited_once()


async def test_soft_quota_account_selection_fallback_and_fulfillment_card_hint(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_24H", 3)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_14D", 8)
    fernet_key = configured_settings
    bot = RecordingBot()

    async with db_setup() as session:
        acc_rich_over = _make_manual_account(
            acc_id=1,
            email="acc1.rich@hotmail.com",
            password="RichPass!1",
            balance_usd=98.07,
            fernet_key=fernet_key,
        )
        acc_rich_over.gifts_sent_24h = 4  # over soft cap 3
        acc_rich_over.gifts_sent_14d = 7
        acc_rich_over.last_gift_at = datetime.now(tz=timezone.utc) - timedelta(hours=1)

        acc_mid_over = _make_manual_account(
            acc_id=2,
            email="acc2.mid@hotmail.com",
            password="MidPass!2",
            balance_usd=60.00,
            fernet_key=fernet_key,
        )
        acc_mid_over.gifts_sent_24h = 5
        acc_mid_over.gifts_sent_14d = 6
        acc_mid_over.last_gift_at = datetime.now(tz=timezone.utc) - timedelta(hours=1)

        acc_under_quota = _make_manual_account(
            acc_id=3,
            email="acc3.under@hotmail.com",
            password="UnderPass!3",
            balance_usd=45.00,
            fernet_key=fernet_key,
        )
        acc_under_quota.gifts_sent_24h = 1
        acc_under_quota.gifts_sent_14d = 2

        acc_disabled = _make_manual_account(
            acc_id=4,
            email="acc4.disabled@hotmail.com",
            password="DisPass!4",
            balance_usd=500.00,
            fernet_key=fernet_key,
        )
        acc_disabled.status = MSAccountStatus.disabled.value

        # 1. When under-quota funded account exists, prefer it over over-quota accounts
        chosen_pref = select_eligible_ms_account(
            [acc_rich_over, acc_mid_over, acc_under_quota, acc_disabled],
            Decimal("29.99"),
            max_gifts_24h=3,
            max_gifts_14d=8,
        )
        assert chosen_pref is acc_under_quota

        # 2. When all funded active accounts are over soft quota, fall back to highest-balance active account
        chosen_fallback = select_eligible_ms_account(
            [acc_mid_over, acc_rich_over, acc_disabled],
            Decimal("29.99"),
            max_gifts_24h=3,
            max_gifts_14d=8,
        )
        assert chosen_fallback is acc_rich_over

        # 3. Dispatch order with only over-quota acc_rich_over -> dispatches Card with soft hint + Family button
        game = XboxGame(
            product_id="9NFAMILYHINT",
            title="Grand Theft Auto V",
            us_list_price_usd=29.99,
            is_on_sale=False,
        )
        session.add_all([acc_rich_over, game])
        await session.flush()

        order = Order(
            invoice_id="INV-SOFT-QUOTA-1",
            unique_code="UC-SOFT-QUOTA-1",
            digiseller_product_id=777201,
            xbox_product_id="9NFAMILYHINT",
            sell_price_usd=39.99,
            status=OrderStatus.new.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

        assigned_id = await dispatch_assisted_order(session, order_id, bot)
        assert assigned_id == acc_rich_over.id

    assert len(bot.sent_payloads) == 1
    card_text = bot.sent_payloads[0]["text"]
    assert (
        "⚠️ Soft Gift Quota Reached (4/7) — "
        "Try normal Gift first; if MS blocks it, click the Family Delivery button below."
    ) in card_text

    markup: InlineKeyboardMarkup = bot.sent_payloads[0]["reply_markup"]
    flat_buttons = [btn for row in markup.inline_keyboard for btn in row]
    assert any(
        btn.text == "👨👩👧 إرسال عرض Family للعميل"
        and btn.callback_data == f"send_family_offer:{order_id}"
        for btn in flat_buttons
    )


async def test_send_family_delivery_offer_template_and_manual_fallback(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    from src.modules.digiseller_client.auth import DigisellerAuth
    from src.modules.digiseller_client.client import DigisellerClient

    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    async with db_setup() as session:
        game_real = XboxGame(
            product_id="9NFAMILY0001",
            title="Cyberpunk 2077",
            us_list_price_usd=59.99,
            us_sale_price_usd=29.99,
            is_on_sale=True,
        )
        game_manual = XboxGame(
            product_id="MANUAL000001",
            title="Manual Custom Title",
            us_list_price_usd=25.00,
            is_on_sale=False,
        )
        session.add_all([game_real, game_manual])
        await session.flush()

        o_real = Order(
            invoice_id="INV-FAM-REAL-1",
            unique_code="UC-FAM-REAL-1",
            digiseller_product_id=777301,
            xbox_product_id="9NFAMILY0001",
            sell_price_usd=39.99,
            status=OrderStatus.processing.value,
        )
        o_manual = Order(
            invoice_id="INV-FAM-MAN-2",
            unique_code="UC-FAM-MAN-2",
            digiseller_product_id=777302,
            xbox_product_id="MANUAL000001",
            sell_price_usd=34.99,
            status=OrderStatus.processing.value,
        )
        session.add_all([o_real, o_manual])
        await session.flush()
        o_real_id, o_manual_id = o_real.id, o_manual.id

    expected_real_url = "https://www.xbox.com/en-US/games/store/-/9NFAMILY0001"
    async with db_setup() as session:
        ok1 = await send_family_delivery_offer(session, o_real_id, digiseller, bot)
        assert ok1 is True

    digiseller.reply_to_chat.assert_awaited_once()
    sent_inv, sent_msg = digiseller.reply_to_chat.await_args.args
    assert sent_inv == "INV-FAM-REAL-1"
    assert sent_msg == format_family_delivery_offer_message(expected_real_url)
    assert "🇬🇧 ENGLISH VERSION" in sent_msg
    assert "━━━━━━━━━━━━━━━━━━━━" in sent_msg
    assert "🇷🇺 RUSSIAN VERSION" in sent_msg
    assert '"You can open the Xbox link"' in sent_msg
    assert "Incognito / Private browser window" in sent_msg
    assert "Инкогнито (приватном режиме браузера)" in sent_msg
    assert expected_real_url in sent_msg

    confirm_text = bot.sent_messages[-1]
    assert f"Order #{o_real_id}." in confirm_text
    assert '"You can open the Xbox link"' in confirm_text
    assert "[✅ تم التسليم يدوياً]" in confirm_text

    # Manual placeholder game uses Xbox Store search fallback URL
    digiseller.reply_to_chat.reset_mock()
    async with db_setup() as session:
        ok2 = await send_family_delivery_offer(session, o_manual_id, digiseller, bot)
        assert ok2 is True
    sent_inv2, sent_msg2 = digiseller.reply_to_chat.await_args.args
    assert sent_inv2 == "INV-FAM-MAN-2"
    assert "https://www.xbox.com/en-US/games/search?q=Manual%20Custom%20Title" in sent_msg2

    # Real DigisellerClient respects DRY_RUN=True (zero outbound HTTP requests)
    monkeypatch.setattr(settings, "DRY_RUN", True)
    http_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        http_calls.append(str(request.url))
        return httpx.Response(200, json={"retval": 0})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        real_client = DigisellerClient(
            DigisellerAuth(12345, "secret-key"),
            http,
        )
        async with db_setup() as session:
            assert (
                await send_family_delivery_offer(session, o_real_id, real_client, bot)
                is True
            )
    assert http_calls == []
