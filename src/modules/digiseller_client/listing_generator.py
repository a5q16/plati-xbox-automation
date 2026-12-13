"""
src/modules/digiseller_client/listing_generator.py
==================================================
Bilingual RU/EN SEO listing copy and cover-badge image generator for
Digiseller 25-digit Xbox US Digital Key listings.

- ``generate_listing_copy`` produces clean deterministic RU/EN copy by default
  and optionally enhances it via an OpenAI-compatible chat completions API
  when ``LLM_API_KEY`` is configured (falling back safely to templates on any
  error).
- ``generate_cover_image`` downloads ``cover_url`` (or renders a clean dark
  Xbox-themed fallback canvas if ``None`` or offline) and composites crisp
  marketplace badges (``"XBOX SERIES X|S"``, ``"25-DIGIT KEY"``,
  ``"US • INSTANT"``), returning PNG bytes.
"""

from __future__ import annotations

import json
import os
import re
from io import BytesIO
from pathlib import Path
from typing import Any

import httpx
from loguru import logger
from PIL import Image, ImageDraw, ImageFont, ImageOps, UnidentifiedImageError
from pydantic import BaseModel

from src.core.config import settings
from src.core.schemas import XboxGameData

COVER_BADGES: tuple[str, str, str] = (
    "XBOX SERIES X|S",
    "25-DIGIT KEY",
    "US • INSTANT",
)

DEFAULT_LLM_BASE_URL = "https://api.openai.com/v1"
DEFAULT_LLM_MODEL = "gpt-4o-mini"
DEFAULT_LLM_TIMEOUT_S = 15.0
DEFAULT_COVER_TIMEOUT_S = 15.0
DEFAULT_COVER_SIZE: tuple[int, int] = (800, 800)
MAX_TITLE_LENGTH = 100
COMPACT_TITLE_LENGTH = 85
_TITLE_EDITION_OR_COLLECTION_RE = re.compile(
    r"(?i)\b(?:"
    r"reloaded\s+edition|definitive\s+edition|complete\s+edition|enhanced\s+edition|"
    r"standard\s+edition|deluxe\s+edition|ultimate\s+edition|gold\s+edition|"
    r"premium\s+edition|collector'?s\s+edition|special\s+edition|"
    r"game\s+of\s+the\s+year|goty|remastered|director'?s\s+cut|"
    r"saga\s+bundle|trilogy|collection|anthology|bundle|edition"
    r")\b"
)
OFFICIAL_XBOX_REDEEM_URL = "https://www.xbox.com/en-us/redeem"
_URL_REGEX = re.compile(r"https?://[^\s<>\"')\]}]+", re.IGNORECASE)
_VERCEL_DOMAIN_REGEX = re.compile(r"\b[a-z0-9.-]+\.vercel\.app(?:/[^\s<>\"')\]}]*)?", re.IGNORECASE)
_TRADEMARK_RE = re.compile(r"[™®©]+")
_PAREN_PLATFORM_RE = re.compile(
    r"[\(\[]\s*(?:for\s+)?xbox(?:\s*(?:one|series\s*[xs/|&\s]*|live|360|store|play\s*anywhere|xbox|and|[xs/|&,+-]))*\s*[\)\]]",
    re.IGNORECASE,
)
_COMBINED_PLATFORM_RE = re.compile(
    r"(?:^|\s*[-–—:|/,+&]\s*|\s+)"
    r"(?:for\s+)?xbox\s+(?:one|series\s*(?:x\s*[/|&]?\s*s|xs|x|s))"
    r"(?:\s*(?:&|and|/|\||,|\+)\s*(?:for\s+)?(?:xbox\s+)?(?:one|series\s*(?:x\s*[/|&]?\s*s|xs|x|s)))*",
    re.IGNORECASE,
)
_STANDALONE_PLATFORM_RE = re.compile(
    r"(?:\s*[-–—:|/,+&]\s*|\s+)"
    r"(?:for\s+)?(?:xbox\s+series\s*(?:x\s*[/|&]?\s*s|xs|x|s)|xbox\s+one|xbox)\b",
    re.IGNORECASE,
)
_DUP_PLATFORM_RE = re.compile(
    r"(?:\bxbox(?:\s+(?:one|series\s*(?:x\s*[/|&]?\s*s|xs|x|s)))?"
    r"(?:\s*(?:&|and|/|\||,|\+)\s*(?:xbox\s+)?(?:one|series\s*(?:x\s*[/|&]?\s*s|xs|x|s)))*)",
    re.IGNORECASE,
)

_PROJECT_ROOT = Path(__file__).resolve().parents[3]

_BOLD_FONT_CANDIDATES: tuple[str, ...] = (
    r"C:\Windows\Fonts\segoeuib.ttf",
    r"C:\Windows\Fonts\arialbd.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
)

_REGULAR_FONT_CANDIDATES: tuple[str, ...] = (
    r"C:\Windows\Fonts\segoeui.ttf",
    r"C:\Windows\Fonts\arial.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "/usr/share/fonts/truetype/freefont/FreeSans.ttf",
    "/System/Library/Fonts/Supplemental/Arial.ttf",
)


class ListingCopy(BaseModel):
    """Bilingual RU/EN SEO-optimized title and description copy for Digiseller."""

    title_ru: str
    title_en: str
    description_ru: str
    description_en: str
    used_llm: bool = False


# ------------------------------------------------------------------ #
#  Environment / .env resolution (without modifying src/core/config)   #
# ------------------------------------------------------------------ #


def _read_dotenv_file(path: Path) -> dict[str, str]:
    """Parse simple KEY=VALUE entries from a .env file."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values

    try:
        raw_lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return values

    for raw_line in raw_lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if not key:
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        else:
            # Strip inline comments for unquoted values (e.g. KEY=val # comment)
            val = re.split(r"\s+#", val, maxsplit=1)[0].strip()
        values[key] = val
    return values


def _resolve_env_setting(
    key: str,
    *,
    default: str = "",
    env_file: Path | None = None,
) -> str:
    """
    Resolve an optional configuration value from:
      1. Explicit ``env_file`` (when provided, respects ``os.environ`` and that file only)
      2. CWD ``.env`` when CWD differs from repo root (test chdir isolation)
      3. ``os.environ`` / ``settings`` attribute / repo root ``.env``
    """
    if env_file is not None:
        if key in os.environ:
            return os.environ[key].strip()
        parsed = _read_dotenv_file(env_file)
        if key in parsed:
            return parsed[key].strip()
        return default

    cwd_env = Path(".env")
    root_env = _PROJECT_ROOT / ".env"
    try:
        cwd_differs = cwd_env.resolve() != root_env.resolve()
    except OSError:
        cwd_differs = False

    if cwd_differs:
        if key in os.environ:
            return os.environ[key].strip()
        if cwd_env.is_file():
            parsed = _read_dotenv_file(cwd_env)
            if key in parsed:
                return parsed[key].strip()
        return default

    if key in os.environ:
        return os.environ[key].strip()

    attr_val = getattr(settings, key, None)
    if attr_val is not None:
        return str(attr_val).strip()

    for path in (cwd_env, root_env):
        parsed = _read_dotenv_file(path)
        if key in parsed:
            return parsed[key].strip()

    return default


# ------------------------------------------------------------------ #
#  Listing Copy Generation (Templates + Optional OpenAI Endpoint)      #
# ------------------------------------------------------------------ #


def _strip_platform_noise(title: str) -> str:
    """Strip embedded/trailing Xbox platform noise and trademark symbols from a raw store title."""
    original = " ".join((title or "").split())
    if not original:
        return "Xbox Game"

    cleaned = _TRADEMARK_RE.sub("", original)
    cleaned = _PAREN_PLATFORM_RE.sub(" ", cleaned)
    cleaned = _COMBINED_PLATFORM_RE.sub(" ", cleaned)
    cleaned = _STANDALONE_PLATFORM_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = re.sub(r"^[\s\-–—:|/,+&]+|[\s\-–—:|/,+&]+$", "", cleaned).strip()
    cleaned = re.sub(r"\s+[-–—/|]\s*$", "", cleaned).strip()
    return cleaned or original


def _format_display_title(title: str, edition: str | None) -> str:
    """Combine cleaned game title and edition without duplicating platform noise or edition."""
    clean_title = _strip_platform_noise(title)
    if not edition:
        return clean_title

    clean_edition = " ".join(edition.split())
    if not clean_edition:
        return clean_title

    if clean_edition.lower() in clean_title.lower():
        return clean_title

    edition_core = re.sub(r"(?i)\s+edition$", "", clean_edition).strip()
    if edition_core and re.search(rf"(?i)\b{re.escape(edition_core)}\b", clean_title):
        return clean_title

    if clean_edition.lower() in {"standard", "standard edition"} and (
        _TITLE_EDITION_OR_COLLECTION_RE.search(clean_title)
    ):
        return clean_title

    edition_label = (
        clean_edition if "edition" in clean_edition.lower() else f"{clean_edition} Edition"
    )
    return f"{clean_title} {edition_label}"


_EN_TITLE_SUFFIXES: tuple[str, ...] = (
    " — Xbox Series X|S 25-Digit Key (US) | Instant",
    " — Xbox Series X|S KEY (US)",
    " — Xbox KEY (US)",
)
_RU_TITLE_SUFFIXES: tuple[str, ...] = (
    " — КЛЮЧ 25 символов Xbox Series X|S (US)",
    " — КЛЮЧ Xbox Series X|S (US)",
    " — КЛЮЧ Xbox (US)",
)


def _build_title_with_preserved_suffix(
    display_name: str,
    *,
    is_ru: bool,
    max_length: int = COMPACT_TITLE_LENGTH,
) -> str:
    """
    Pick the richest SEO suffix that fits within ``max_length`` without truncating
    off ``KEY`` / ``КЛЮЧ`` or ``(US)``; if even the compact suffix exceeds ``max_length``,
    trim ``display_name`` cleanly before appending the compact fallback suffix.
    """
    suffix_candidates = _RU_TITLE_SUFFIXES if is_ru else _EN_TITLE_SUFFIXES
    fallback_suffix = suffix_candidates[-1]
    clean_name = " ".join(display_name.split()) or "Xbox Game"
    for suffix in suffix_candidates:
        candidate = f"{clean_name}{suffix}"
        if len(candidate) <= max_length:
            return candidate

    available = max(8, max_length - len(fallback_suffix))
    clipped_name = clean_name
    if len(clipped_name) > available:
        word_cut = clipped_name[:available].rsplit(" ", 1)[0].rstrip(" -|—/,")
        clipped_name = word_cut or clipped_name[:available].rstrip(" -|—/,")
    return f"{clipped_name}{fallback_suffix}"[:max_length]


def _dedupe_platform_phrases(text: str) -> str:
    """Remove redundant earlier Xbox platform phrases when a title contains more than one."""
    clean = " ".join(text.split())
    matches = list(_DUP_PLATFORM_RE.finditer(clean))
    if len(matches) <= 1:
        return clean

    # Keep the final platform mention (in the marketplace suffix) and strip earlier noise
    parts: list[str] = []
    cursor = 0
    for match in matches[:-1]:
        parts.append(clean[cursor : match.start()])
        cursor = match.end()
    parts.append(clean[cursor:])
    deduped = re.sub(r"\s{2,}", " ", "".join(parts))
    deduped = re.sub(r"\s+([—\-|])", r" \1", deduped)
    deduped = re.sub(r"([—\-|])\s*\1+", r"\1", deduped)
    return deduped.strip()


def _sanitize_public_urls(text: str) -> str:
    """Remove any URL other than Microsoft's official redemption link (no external portals/.vercel.app)."""
    def _replace_url(match: re.Match[str]) -> str:
        cand = match.group(0).rstrip(".,;:!?")
        if cand.rstrip("/").lower() == OFFICIAL_XBOX_REDEEM_URL.lower():
            trailing = match.group(0)[len(cand) :]
            return f"{OFFICIAL_XBOX_REDEEM_URL}{trailing}"
        return ""

    cleaned = _URL_REGEX.sub(_replace_url, text)
    cleaned = _VERCEL_DOMAIN_REGEX.sub("", cleaned)
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def build_template_listing_copy(game: XboxGameData, portal_url: str = "") -> ListingCopy:
    """
    Build deterministic, trust-compliant RU + EN Plati listing copy.

    Zero external portal / ``.vercel.app`` URLs are embedded in public descriptions;
    only Microsoft's official ``https://www.xbox.com/en-us/redeem`` link is included.
    """
    del portal_url
    display_name = _format_display_title(game.title, game.edition)

    title_en = _build_title_with_preserved_suffix(display_name, is_ru=False)
    title_ru = _build_title_with_preserved_suffix(display_name, is_ru=True)

    description_en = (
        f"🎮 {display_name}\n\n"
        "✅ Type: Digital Activation Key — 25-digit\n"
        "✅ Region: United States (US) — region change / US VPN required ONLY during activation\n"
        "✅ Platforms: Xbox One, Xbox Series X|S\n"
        "✅ Delivery & Binding: Permanent activation directly on your own personal Microsoft / Xbox account (no account password needed)\n\n"
        "📋 How to Redeem:\n"
        "1. Turn on a US VPN (required only while redeeming the key).\n"
        f"2. Open Microsoft's official redemption page: {OFFICIAL_XBOX_REDEEM_URL}\n"
        "3. Sign in to your personal Microsoft / Xbox account and enter the 25-digit key.\n"
        "4. Disable VPN after activation — the game is bound permanently to your library.\n\n"
        "🛠️ Optional Activation Help: Need help activating the key on your account? "
        "Select the optional paid checkbox (+$2) above before checkout.\n\n"
        "🛡️ Guarantee & Terms: Replacement or refund is guaranteed if the key fails to activate. "
        "Please record a continuous, unedited video from purchase start until activation attempt is completed. "
        "Digital goods of proper quality are non-refundable once delivered."
    )

    description_ru = (
        f"🎮 {display_name}\n\n"
        "✅ Тип товара: Цифровой ключ активации — 25 символов\n"
        "✅ Регион активации: США (US) — смена региона / US VPN требуются ТОЛЬКО во время активации\n"
        "✅ Платформы: Xbox One, Xbox Series X|S\n"
        "✅ Активация: На ваш личный аккаунт Microsoft / Xbox (логин и пароль не требуются — игра привязывается навсегда)\n\n"
        "📋 Инструкция по активации:\n"
        "1. Включите US VPN (нужен только на момент погашения ключа).\n"
        f"2. Перейдите на официальную страницу активации Microsoft: {OFFICIAL_XBOX_REDEEM_URL}\n"
        "3. Войдите в свой личный аккаунт Microsoft / Xbox и введите полученный 25-значный ключ.\n"
        "4. После активации отключите VPN. Для загрузки игры при необходимости смените регион консоли с РФ на другой.\n\n"
        "🛠️ Помощь с активацией: Если нужна помощь с активацией ключа на ваш аккаунт, "
        "отметьте дополнительную платную опцию (+$2) выше перед оплатой.\n\n"
        "🛡️ Гарантия и условия: Замена или возврат гарантированы, если ключ не сработает. "
        "Покупатель обязан вести непрерывную видеозапись экрана с момента оплаты до завершения попытки активации. "
        "Цифровые товары надлежащего качества после доставки возврату не подлежат."
    )

    return ListingCopy(
        title_ru=title_ru,
        title_en=title_en,
        description_ru=description_ru,
        description_en=description_en,
        used_llm=False,
    )


def _build_chat_completions_url(base_url: str) -> str:
    clean = base_url.strip().rstrip("/") or DEFAULT_LLM_BASE_URL
    if clean.endswith("/chat/completions"):
        return clean
    return f"{clean}/chat/completions"


def _strip_markdown_fences(raw_text: str) -> str:
    stripped = raw_text.strip()
    if stripped.startswith("```"):
        stripped = re.sub(r"^```(?:json)?\s*", "", stripped, flags=re.IGNORECASE)
        stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def _finalize_llm_title(raw_title: str, *, is_ru: bool) -> str:
    """Deduplicate Xbox platform tokens and enforce <= 85 chars while keeping KEY/КЛЮЧ + (US)."""
    deduped = _dedupe_platform_phrases(raw_title)
    if len(deduped) <= COMPACT_TITLE_LENGTH:
        return deduped
    base = re.split(r"\s+[—|]\s+|\s+-\s+", deduped, maxsplit=1)[0]
    return _build_title_with_preserved_suffix(
        _strip_platform_noise(base),
        is_ru=is_ru,
        max_length=COMPACT_TITLE_LENGTH,
    )


def _parse_llm_response(raw_content: str, *, portal_url: str = "") -> ListingCopy:
    del portal_url
    cleaned = _strip_markdown_fences(raw_content)
    payload = json.loads(cleaned)
    if not isinstance(payload, dict):
        raise ValueError("LLM JSON response is not an object")

    fields: dict[str, str] = {}
    for field in ("title_ru", "title_en", "description_ru", "description_en"):
        val = payload.get(field)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"LLM response missing non-empty '{field}'")
        fields[field] = _sanitize_public_urls(val)

    if OFFICIAL_XBOX_REDEEM_URL not in fields["description_en"]:
        fields["description_en"] = (
            f"{fields['description_en']}\n\nRedeem at Microsoft official page: {OFFICIAL_XBOX_REDEEM_URL}"
        ).strip()
    if OFFICIAL_XBOX_REDEEM_URL not in fields["description_ru"]:
        fields["description_ru"] = (
            f"{fields['description_ru']}\n\nОфициальная страница активации: {OFFICIAL_XBOX_REDEEM_URL}"
        ).strip()

    return ListingCopy(
        title_ru=_finalize_llm_title(fields["title_ru"], is_ru=True),
        title_en=_finalize_llm_title(fields["title_en"], is_ru=False),
        description_ru=fields["description_ru"],
        description_en=fields["description_en"],
        used_llm=True,
    )


async def _request_llm_copy(
    game: XboxGameData,
    portal_url: str,
    *,
    api_key: str,
    base_url: str,
    model: str,
    http: httpx.AsyncClient,
) -> ListingCopy:
    del portal_url
    display_name = _format_display_title(game.title, game.edition)
    url = _build_chat_completions_url(base_url)

    system_prompt = (
        "You write clean, trustworthy Plati.market / Digiseller marketplace "
        "listings for official 25-digit Xbox US digital game keys. "
        "Return ONLY valid JSON with exact keys: "
        '"title_ru", "title_en", "description_ru", "description_en". '
        "STRICT URL POLICY: You are strictly FORBIDDEN from including any URL, "
        "website, portal, or .vercel.app link OTHER than Microsoft's official "
        f"redemption URL: {OFFICIAL_XBOX_REDEEM_URL}. "
        "Every description MUST clearly state: "
        "(1) 25-digit Xbox One / Xbox Series X|S digital activation key, "
        "(2) United States (US) region — US VPN / region change required only during activation, "
        "(3) permanent binding to buyer's own Microsoft account, "
        f"(4) 4-step redemption using ONLY {OFFICIAL_XBOX_REDEEM_URL}, "
        "(5) optional paid activation help (+$2 checkbox above checkout), "
        "(6) continuous video recording required from purchase to activation + digital goods non-refundable once delivered."
    )
    user_prompt = (
        f"Game: {display_name}\n"
        f"Product ID: {game.product_id}\n"
        f"Edition: {game.edition or 'Standard'}\n"
        f"Allowed URL (the ONLY link permitted): {OFFICIAL_XBOX_REDEEM_URL}\n"
        f"Keep titles strictly <= {MAX_TITLE_LENGTH} chars, never repeat Xbox platform strings twice, "
        "and always preserve KEY / КЛЮЧ and (US) in both English and Russian titles."
    )

    response = await http.post(
        url,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        json={
            "model": model,
            "temperature": 0.4,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        },
        timeout=DEFAULT_LLM_TIMEOUT_S,
    )
    response.raise_for_status()
    data: Any = response.json()
    choices = data.get("choices") if isinstance(data, dict) else None
    if not isinstance(choices, list) or not choices:
        raise ValueError("LLM response missing choices")
    message = choices[0].get("message") if isinstance(choices[0], dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, str) or not content.strip():
        raise ValueError("LLM response missing message content")

    return _parse_llm_response(content)


async def generate_listing_copy(
    game: XboxGameData,
    portal_url: str = "",
    *,
    httpx_client: httpx.AsyncClient | None = None,
    env_file: Path | None = None,
) -> ListingCopy:
    """
    Generate bilingual RU/EN SEO-optimized listing copy for a 25-digit Xbox US key.

    Uses deterministic RU/EN templates by default. If ``LLM_API_KEY`` is set
    in ``.env`` / environment, calls an OpenAI-compatible chat completions endpoint
    and falls back safely to the deterministic template on any error.
    """
    fallback = build_template_listing_copy(game, portal_url)
    api_key = _resolve_env_setting("LLM_API_KEY", env_file=env_file)
    if not api_key:
        return fallback

    base_url = (
        _resolve_env_setting("LLM_API_BASE_URL", default="", env_file=env_file)
        or _resolve_env_setting(
            "LLM_BASE_URL", default=DEFAULT_LLM_BASE_URL, env_file=env_file
        )
        or DEFAULT_LLM_BASE_URL
    )
    model = _resolve_env_setting(
        "LLM_MODEL", default=DEFAULT_LLM_MODEL, env_file=env_file
    ) or DEFAULT_LLM_MODEL

    try:
        if httpx_client is not None:
            return await _request_llm_copy(
                game,
                portal_url.strip(),
                api_key=api_key,
                base_url=base_url,
                model=model,
                http=httpx_client,
            )
        async with httpx.AsyncClient(follow_redirects=True) as managed_client:
            return await _request_llm_copy(
                game,
                portal_url.strip(),
                api_key=api_key,
                base_url=base_url,
                model=model,
                http=managed_client,
            )
    except Exception as exc:
        logger.warning(
            "LLM listing copy generation failed for {title} ({err}); falling back to template",
            title=game.title,
            err=exc,
        )
        return fallback


# ------------------------------------------------------------------ #
#  Cover Image Generation (Pillow + Async Download / Dark Fallback)    #
# ------------------------------------------------------------------ #


def _load_font(size: int, *, bold: bool = True) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates = _BOLD_FONT_CANDIDATES if bold else _REGULAR_FONT_CANDIDATES
    for font_path in candidates:
        if Path(font_path).is_file():
            try:
                return ImageFont.truetype(font_path, size=size)
            except OSError:
                continue
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def _create_vertical_gradient(
    width: int,
    height: int,
    top_rgba: tuple[int, int, int, int],
    bottom_rgba: tuple[int, int, int, int],
) -> Image.Image:
    strip = Image.new("RGBA", (1, height))
    denom = max(height - 1, 1)
    pixels = [
        tuple(
            int(top_rgba[ch] + (bottom_rgba[ch] - top_rgba[ch]) * y / denom)
            for ch in range(4)
        )
        for y in range(height)
    ]
    strip.putdata(pixels)
    return strip.resize((width, height), Image.Resampling.BILINEAR)


def _measure_text(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
) -> tuple[int, int, int, int]:
    return draw.textbbox((0, 0), text, font=font)


def _wrap_text(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
    max_width: int,
    max_lines: int = 3,
) -> list[str]:
    words = text.split()
    if not words:
        return ["Xbox Digital Key"]

    lines: list[str] = []
    current = ""
    truncated = False

    for idx, word in enumerate(words):
        candidate = f"{current} {word}".strip() if current else word
        bbox = _measure_text(draw, candidate, font)
        if bbox[2] - bbox[0] <= max_width:
            current = candidate
            continue

        if current:
            lines.append(current)
            current = ""
            if len(lines) >= max_lines:
                truncated = True
                break

        word_bbox = _measure_text(draw, word, font)
        if word_bbox[2] - word_bbox[0] <= max_width:
            current = word
        else:
            chunk = ""
            for ch_idx, ch in enumerate(word):
                test_chunk = chunk + ch
                ch_bbox = _measure_text(draw, test_chunk, font)
                if ch_bbox[2] - ch_bbox[0] <= max_width or not chunk:
                    chunk = test_chunk
                else:
                    lines.append(chunk)
                    chunk = ch
                    if len(lines) >= max_lines:
                        truncated = ch_idx < len(word) or idx < len(words) - 1
                        chunk = ""
                        break
            current = chunk
            if truncated:
                break

    if current and len(lines) < max_lines:
        lines.append(current)
    elif current and len(lines) >= max_lines:
        truncated = True

    if truncated and lines:
        last = lines[-1]
        while last:
            ebbox = _measure_text(draw, f"{last}…", font)
            if ebbox[2] - ebbox[0] <= max_width:
                break
            last = last[:-1].rstrip()
        lines[-1] = f"{last}…" if last else "…"

    return lines[:max_lines]


def _build_fallback_background(
    size: tuple[int, int],
    title: str,
    edition: str | None,
) -> Image.Image:
    width, height = size
    canvas = _create_vertical_gradient(
        width,
        height,
        top_rgba=(11, 16, 22, 255),
        bottom_rgba=(16, 40, 26, 255),
    )

    overlay = Image.new("RGBA", size, (0, 0, 0, 0))
    odraw = ImageDraw.Draw(overlay)

    # Subtle geometric Xbox-green glow & framing lines
    odraw.ellipse(
        (int(width * 0.12), int(height * 0.14), int(width * 0.88), int(height * 0.86)),
        fill=(16, 124, 16, 42),
    )
    odraw.rectangle((0, 0, width, 8), fill=(16, 124, 16, 255))
    odraw.rectangle((0, height - 8, width, height), fill=(16, 124, 16, 255))
    canvas = Image.alpha_composite(canvas, overlay)

    draw = ImageDraw.Draw(canvas)
    clean_title = " ".join(title.split()) or "Xbox Digital Game"
    title_font_size = max(34, int(width * 0.068))
    if len(clean_title) > 28:
        title_font_size = max(30, int(width * 0.056))
    title_font = _load_font(title_font_size, bold=True)

    max_text_width = int(width * 0.82)
    lines = _wrap_text(draw, clean_title, title_font, max_text_width, max_lines=3)
    line_heights = []
    for line in lines:
        bbox = _measure_text(draw, line, title_font)
        line_heights.append(bbox[3] - bbox[1])
    line_gap = max(12, int(title_font_size * 0.25))
    total_text_h = sum(line_heights) + line_gap * max(len(lines) - 1, 0)

    y_cursor = int(height * 0.44 - total_text_h / 2)
    for line, line_h in zip(lines, line_heights, strict=True):
        bbox = _measure_text(draw, line, title_font)
        line_w = bbox[2] - bbox[0]
        x = int((width - line_w) / 2 - bbox[0])
        y = y_cursor - bbox[1]
        draw.text((x, y), line, font=title_font, fill=(245, 248, 250, 255))
        y_cursor += line_h + line_gap

    subtitle = "DIGITAL LICENSE • MICROSOFT STORE US"
    if edition and edition.strip():
        ed_clean = " ".join(edition.split()).upper()
        if "EDITION" not in ed_clean:
            ed_clean = f"{ed_clean} EDITION"
        subtitle = f"{ed_clean} • MICROSOFT STORE US"

    sub_font = _load_font(max(18, int(width * 0.026)), bold=True)
    sub_bbox = _measure_text(draw, subtitle, sub_font)
    sub_w = sub_bbox[2] - sub_bbox[0]
    sub_x = int((width - sub_w) / 2 - sub_bbox[0])
    sub_y = y_cursor + 18 - sub_bbox[1]
    draw.text((sub_x, sub_y), subtitle, font=sub_font, fill=(134, 239, 172, 235))

    return canvas


def _apply_edge_scrims(canvas: Image.Image) -> Image.Image:
    width, height = canvas.size
    top_h = max(120, int(height * 0.19))
    bottom_h = max(140, int(height * 0.23))

    top_scrim = _create_vertical_gradient(width, top_h, (8, 12, 16, 200), (8, 12, 16, 0))
    bottom_scrim = _create_vertical_gradient(width, bottom_h, (8, 12, 16, 0), (8, 12, 16, 225))

    scrim_layer = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
    scrim_layer.paste(top_scrim, (0, 0))
    scrim_layer.paste(bottom_scrim, (0, height - bottom_h))
    return Image.alpha_composite(canvas, scrim_layer)


def _draw_pill_badge(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
    *,
    x: int,
    y: int,
    fill: tuple[int, int, int, int],
    outline: tuple[int, int, int, int],
    text_color: tuple[int, int, int, int],
    align_right: bool = False,
    align_bottom: bool = False,
    pad_x: int = 20,
    pad_y: int = 12,
    radius: int = 12,
) -> None:
    bbox = _measure_text(draw, text, font)
    text_w = bbox[2] - bbox[0]
    text_h = bbox[3] - bbox[1]
    box_w = text_w + pad_x * 2
    box_h = text_h + pad_y * 2

    left = x - box_w if align_right else x
    top = y - box_h if align_bottom else y
    right = left + box_w
    bottom = top + box_h

    draw.rounded_rectangle(
        (left, top, right, bottom),
        radius=radius,
        fill=fill,
        outline=outline,
        width=2,
    )

    text_x = left + pad_x - bbox[0]
    text_y = top + pad_y - bbox[1]
    draw.text((text_x, text_y), text, font=font, fill=text_color)


def render_cover_image(
    base_image_bytes: bytes | None,
    title: str,
    edition: str | None = None,
    *,
    size: tuple[int, int] = DEFAULT_COVER_SIZE,
) -> bytes:
    """
    Composite crisp Xbox key badges onto downloaded cover art (or a dark fallback).

    Badges overlaid:
      - ``"XBOX SERIES X|S"`` (top-left)
      - ``"25-DIGIT KEY"`` (bottom-left)
      - ``"US • INSTANT"`` (bottom-right)
      - Optional edition pill (top-right, when ``edition`` is non-empty)
    """
    canvas: Image.Image | None = None
    if base_image_bytes:
        try:
            with Image.open(BytesIO(base_image_bytes)) as src:
                oriented = ImageOps.exif_transpose(src)
                fitted = ImageOps.fit(
                    oriented.convert("RGBA"),
                    size,
                    method=Image.Resampling.LANCZOS,
                )
            canvas = _apply_edge_scrims(fitted)
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            logger.warning("Invalid cover image bytes ({err}); using dark fallback", err=exc)
            canvas = None

    if canvas is None:
        canvas = _build_fallback_background(size, title, edition)

    width, height = canvas.size
    margin = max(24, int(width * 0.038))
    badge_font = _load_font(max(20, int(width * 0.03)), bold=True)
    small_font = _load_font(max(18, int(width * 0.025)), bold=True)

    badge_layer = Image.new("RGBA", size, (0, 0, 0, 0))
    draw = ImageDraw.Draw(badge_layer)

    # Top-left: XBOX SERIES X|S
    _draw_pill_badge(
        draw,
        COVER_BADGES[0],
        badge_font,
        x=margin,
        y=margin,
        fill=(16, 124, 16, 240),
        outline=(134, 239, 172, 230),
        text_color=(255, 255, 255, 255),
    )

    # Top-right (optional): Edition pill
    if edition and edition.strip():
        ed_text = " ".join(edition.split()).upper()
        if "EDITION" not in ed_text:
            ed_text = f"{ed_text} EDITION"
        _draw_pill_badge(
            draw,
            ed_text,
            small_font,
            x=width - margin,
            y=margin,
            fill=(17, 24, 39, 230),
            outline=(245, 158, 11, 235),
            text_color=(253, 230, 138, 255),
            align_right=True,
        )

    # Bottom-left: 25-DIGIT KEY
    _draw_pill_badge(
        draw,
        COVER_BADGES[1],
        badge_font,
        x=margin,
        y=height - margin,
        fill=(15, 23, 42, 238),
        outline=(56, 189, 248, 225),
        text_color=(248, 250, 252, 255),
        align_bottom=True,
    )

    # Bottom-right: US • INSTANT
    _draw_pill_badge(
        draw,
        COVER_BADGES[2],
        badge_font,
        x=width - margin,
        y=height - margin,
        fill=(22, 163, 74, 242),
        outline=(187, 247, 208, 235),
        text_color=(255, 255, 255, 255),
        align_right=True,
        align_bottom=True,
    )

    composed = Image.alpha_composite(canvas, badge_layer).convert("RGB")
    buf = BytesIO()
    composed.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


async def _download_cover_bytes(
    cover_url: str,
    *,
    http: httpx.AsyncClient,
) -> bytes | None:
    try:
        response = await http.get(cover_url, timeout=DEFAULT_COVER_TIMEOUT_S)
    except httpx.HTTPError as exc:
        logger.warning(
            "Cover image download failed for {url} ({err}); using fallback",
            url=cover_url,
            err=exc,
        )
        return None

    if response.status_code >= 400 or not response.content:
        logger.warning(
            "Cover image HTTP {status} for {url}; using fallback",
            status=response.status_code,
            url=cover_url,
        )
        return None
    return response.content


async def generate_cover_image(
    cover_url: str | None,
    title: str,
    edition: str | None = None,
    *,
    httpx_client: httpx.AsyncClient | None = None,
    size: tuple[int, int] = DEFAULT_COVER_SIZE,
) -> bytes:
    """
    Download ``cover_url`` (or render a clean dark fallback if ``None`` or offline)
    and overlay crisp marketplace badges, returning PNG bytes.
    """
    clean_url = cover_url.strip() if cover_url else ""
    base_bytes: bytes | None = None

    if clean_url:
        if httpx_client is not None:
            base_bytes = await _download_cover_bytes(clean_url, http=httpx_client)
        else:
            async with httpx.AsyncClient(follow_redirects=True) as managed_client:
                base_bytes = await _download_cover_bytes(clean_url, http=managed_client)

    return render_cover_image(base_bytes, title, edition, size=size)
