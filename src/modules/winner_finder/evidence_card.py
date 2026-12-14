"""
src/modules/winner_finder/evidence_card.py
==========================================
Bilingual Arabic/English Evidence Cards for Phase 3 Winner Finder opportunities.

Reuses ``build_deal_card_keyboard`` (Draft Preview / Edit / Ignore / Reject)
and inspection URL builders from ``src.modules.telegram_bot.deal_cards``.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from loguru import logger

from src.core.config import settings
from src.modules.telegram_bot._helpers import ensure_utc, send_telegram_text
from src.modules.telegram_bot.deal_cards import (
    _format_rate_str,
    _format_sale_countdown,
    build_evidence_card_keyboard,
    build_plati_item_url,
    build_plati_search_url,
    build_xbox_store_url,
)
from src.modules.winner_finder.schemas import ClassificationVerdict, WinnerCandidateEvaluation

_TWO_DP = Decimal("0.01")


def _d2(val: Any) -> Decimal:
    return Decimal(str(val)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _format_age(dt: Optional[datetime], now_utc: datetime) -> str:
    dt_utc = ensure_utc(dt)
    if dt_utc is None:
        return "N/A"
    delta_s = max(0, int((now_utc - dt_utc).total_seconds()))
    if delta_s < 3600:
        return f"{max(1, delta_s // 60)}m ago"
    if delta_s < 86400:
        return f"{delta_s // 3600}h ago"
    return f"{delta_s // 86400}d ago"


def _format_profit_tier_label(winner: WinnerCandidateEvaluation) -> str:
    if winner.profit_tier == "tier_impulse_under_20":
        req = winner.required_profit_usd or (
            settings.winner_impulse_rotation_min_profit_decimal
            if winner.mode == "rotation"
            else settings.winner_impulse_balanced_min_profit_decimal
        )
        return f"Impulse Tier (<$20 Active) >=${req:.2f} [{winner.mode}]"
    if winner.profit_tier == "tier_a_under_30":
        req = winner.required_profit_usd or (
            settings.winner_tier_a_rotation_min_profit_decimal
            if winner.mode == "rotation"
            else settings.winner_tier_a_balanced_min_profit_decimal
        )
        return f"Tier A (<$30 Active) >=${req:.2f} [{winner.mode}]"
    if winner.profit_tier == "tier_b_30_to_50":
        req = winner.required_profit_usd or (
            settings.winner_tier_b_rotation_min_profit_decimal
            if winner.mode == "rotation"
            else settings.winner_tier_b_balanced_min_profit_decimal
        )
        return f"Tier B ($30-$50 Active) >=${req:.2f} [{winner.mode}]"
    if winner.profit_tier == "tier_c_standard":
        req = winner.required_profit_usd or (
            settings.winner_tier_c_rotation_min_profit_decimal
            if winner.mode == "rotation"
            else settings.min_net_profit_decimal
        )
        return f"Tier C (>=$50/Slow) >=${req:.2f} [{winner.mode}]"
    if winner.profit_tier == "high_velocity_under_50":
        min_low = settings.winner_low_ticket_min_profit_decimal
        return f"<$50 High-Velocity >=${min_low:.2f}"
    min_std = settings.min_net_profit_decimal
    return f"Standard >=${min_std:.2f}"


def _format_rejected_audit_summary(rejected: list[ClassificationVerdict]) -> str:
    if not rejected:
        return "Filtered out 0 suspicious listings"

    counts: Counter[str] = Counter()
    examples_by_bucket: dict[str, ClassificationVerdict] = {}
    for rv in rejected:
        if rv.delivery_type == "account":
            bucket = "account"
        elif rv.delivery_type == "activation":
            bucket = "activation"
        elif rv.delivery_type == "dlc":
            bucket = "DLC"
        elif rv.delivery_type == "service_or_bot":
            bucket = "trading bot" if "bot" in (rv.title + " " + (rv.rejection_reason or "")).lower() else "service"
        else:
            bucket = rv.rejection_reason or "rejected"
        counts[bucket] += 1
        prev = examples_by_bucket.get(bucket)
        if prev is None or rv.price_usd < prev.price_usd:
            examples_by_bucket[bucket] = rv

    parts: list[str] = []
    for bucket, cnt in counts.most_common(4):
        ex = examples_by_bucket[bucket]
        noun = bucket if cnt == 1 else f"{bucket}s"
        parts.append(f"{cnt} {noun} (${ex.price_usd:.2f})")
    return "Filtered out " + ", ".join(parts)


def format_evidence_card(
    winner: WinnerCandidateEvaluation,
    *,
    now: Optional[datetime] = None,
) -> str:
    """
    Format a bilingual Arabic/English Winner Finder Evidence Card containing:
      - Game, Edition, Xbox Store ID, Xbox US Price (List vs Sale + countdown)
      - Financial breakdown (Cost @ rate, Suggested Sell, Net Profit $, ROI %, Tier)
      - Demand Evidence (7d reviews + latest age, 24h delta or 'First snapshot',
        cumulative top-3 sales, Top-3 verified competitors with seller names & USD prices)
      - Decision Audit Trail ("لماذا هذه فرصة حقيقية؟")
      - Direct Xbox US Store & Plati inspection links
    """
    now_utc = ensure_utc(now) or datetime.now(tz=timezone.utc)
    game = winner.xbox_game
    edition = game.edition or "Standard"

    xbox_cost = _d2(winner.xbox_cost_usd)
    list_price = _d2(game.us_list_price_usd)
    if game.is_on_sale and game.us_sale_price_usd is not None and list_price > xbox_cost:
        price_line = f"${xbox_cost:.2f} (Sale from List ${list_price:.2f})"
        sale_window = _format_sale_countdown(game.sale_end_at, now_utc)
    else:
        price_line = f"${list_price:.2f} (Regular US List — Evergreen)"
        sale_window = "Evergreen (not reliant on expiring sale)"

    rate = winner.effective_funding_rate
    net_cost = _d2(xbox_cost * rate)
    sell_price = _d2(winner.suggested_sell_price_usd)
    profit = _d2(winner.expected_net_profit_usd)
    roi_pct = _d2(winner.roi_pct)
    tier_label = _format_profit_tier_label(winner)

    d = winner.demand
    latest_age = _format_age(d.latest_review_at, now_utc)
    reviews_str = (
        f"{d.recent_reviews_7d} (latest: {latest_age})"
        if d.latest_review_at is not None
        else f"{d.recent_reviews_7d} (latest: N/A)"
    )
    delta_str = (
        f"+{d.sales_delta_24h} sales in 24h"
        if d.sales_delta_24h is not None
        else "First snapshot"
    )
    if d.price_7d_min is not None and d.price_7d_max is not None:
        stability_line = (
            f"${d.price_7d_min:.2f}..${d.price_7d_max:.2f} "
            f"(stability={d.price_stability_score:.2f})"
        )
    else:
        stability_line = f"stability={d.price_stability_score:.2f}"

    top3_lines: list[str] = []
    for idx, comp in enumerate(winner.verified_competitors[:3], start=1):
        seller = (comp.seller_name or "").strip() or (
            f"Seller #{comp.seller_id}" if comp.seller_id else "?"
        )
        sales_txt = "hidden" if comp.sales_count < 0 else str(comp.sales_count)
        rev7 = d.per_product_reviews_7d.get(comp.product_id)
        rev_suffix = f", {rev7} rev/7d" if rev7 is not None else ""
        top3_lines.append(
            f"  #{idx} ${comp.price_usd:.2f} — {seller} (PID {comp.product_id}, "
            f"sales={sales_txt}{rev_suffix})"
        )
    top3_block = "\n".join(top3_lines) if top3_lines else "  (None)"

    # Audit trail
    rejected_summary = _format_rejected_audit_summary(winner.rejected_verdicts)
    llm_verdicts = [v for v in winner.all_verdicts if v.llm_invoked]
    if llm_verdicts:
        max_conf = max(v.confidence for v in llm_verdicts)
        llm_line = (
            f"Groq LLM Fallback: Invoked ({len(llm_verdicts)} candidate(s), "
            f"max conf={max_conf:.2f}, model={settings.GROQ_CLASSIFIER_MODEL})"
        )
    else:
        llm_line = "Groq LLM Fallback: Not needed (deterministic Layers 1–3 settled)"

    opp_tag = f"#{winner.opportunity_id}" if winner.opportunity_id is not None else ""
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""

    xbox_url = build_xbox_store_url(game.product_id)
    lowest_pid = winner.verified_competitors[0].product_id if winner.verified_competitors else None
    plati_search_url = build_plati_search_url(game.title)
    link_lines = [f"• Xbox US Store: {xbox_url}"]
    if lowest_pid is not None:
        link_lines.append(f"• Lowest Verified Plati Key: {build_plati_item_url(lowest_pid)}")
    link_lines.append(f"• Plati Search: {plati_search_url}")
    links_block = "\n".join(link_lines)

    return (
        f"🏆 Winner Evidence Card {opp_tag}{mode_tag} | بطاقة دليل فرصة رابحة\n"
        f"🎮 {game.title} | Edition: {edition}\n"
        f"🆔 Xbox Store ID: {game.product_id} | Rank Score: {winner.rank_score:.1f}/100\n\n"
        f"💵 Xbox US Price: {price_line}\n"
        f"⏰ Sale Window: {sale_window}\n"
        f"💳 Cost Breakdown: ${xbox_cost:.2f} × rate {_format_rate_str(rate)} = ${net_cost:.2f} net cost\n"
        f"💰 Suggested Sell Price: ${sell_price:.2f} | Expected Net Profit: ${profit:.2f} (ROI {roi_pct:.1f}%)\n"
        f"🎯 Profit Tier Applied: {tier_label}\n\n"
        f"📊 Demand Evidence | أدلة الطلب الفعلي:\n"
        f"• Recent Reviews (7d): {reviews_str}\n"
        f"• 24h Sales Delta: {delta_str} | Top-3 Cumulative Sales: {d.cumulative_top3_sales}\n"
        f"• 7d Price Range: {stability_line}\n"
        f"• Top-3 Verified 25-Digit Key Competitors:\n"
        f"{top3_block}\n\n"
        f"🛡️ Decision Audit Trail | لماذا هذه فرصة حقيقية؟\n"
        f"• Identity & Delivery: Passed Layers 1–3 (Xbox Platform + Exact {edition} Edition + 25-Digit Key)\n"
        f"• Anomaly Filtering: {rejected_summary}\n"
        f"• {llm_line}\n\n"
        f"🔗 Inspection Links | روابط الفحص:\n"
        f"{links_block}"
    )


async def send_evidence_card(
    bot: Any,
    winner: WinnerCandidateEvaluation,
    *,
    chat_id: Optional[int] = None,
    now: Optional[datetime] = None,
) -> Any:
    """
    Send a Winner Finder Evidence Card to Telegram admin, reusing the existing
    Draft Preview / Edit / Ignore / Reject inline keyboard from ``deal_cards.py``.
    """
    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID
    if target_chat_id <= 0:
        logger.warning("Skipping send_evidence_card: TELEGRAM_ADMIN_ID is not configured.")
        return None

    text = format_evidence_card(winner, now=now)
    keyboard = (
        build_evidence_card_keyboard(int(winner.opportunity_id))
        if winner.opportunity_id is not None
        else None
    )
    if settings.DRY_RUN:
        logger.info(
            "[DRY_RUN] Sending Winner Evidence Card opp_id={} xbox_id={} rank={:.1f}",
            winner.opportunity_id,
            winner.xbox_game.product_id,
            winner.rank_score,
        )
    return await send_telegram_text(bot, target_chat_id, text, reply_markup=keyboard)
