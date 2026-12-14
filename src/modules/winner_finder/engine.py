"""
src/modules/winner_finder/engine.py
===================================
Two-Stage Winner Finder Evaluation Engine:
  - Stage 1 (Hard Eligibility Gates):
      1. Valid Xbox US giftable SKU with fresh price data
      2. At least 1 verified ``key_25digit`` competitor (after 4-layer classification)
      3. Deterministic pricing via LOCKED ``src/core/pricing.py``
         (``calculate_net_profit`` + active DB account conservative funding rate)
      4. Tiered Profit Gate:
           - ``< $50.00`` AND high velocity (``recent_reviews_7d >= 3`` OR
             ``sales_delta_24h >= 2``) -> require ``>= $1.75`` (``high_velocity_under_50``)
           - Otherwise -> require ``>= MIN_NET_PROFIT_USD`` (``$3.50``, ``standard_350``)
      5. Skip games actively listed in ``DigisellerListing`` or ignored/published/approved
  - Stage 2 (Transparent Composite Ranking — ONLY among Hard-Gate winners):
      Scores on current demand, net profit + ROI %, competitor sweet spot,
      7-day price stability, and sale-window runway.
  - Persists qualifying winners to ``MarketOpportunity(status="pending_approval")``,
    writes ``CompetitorPriceHistory`` observations, and updates
    ``SystemSetting("PLATI_COMP_CACHE:{xbox_product_id}")`` including ``excluded_pids``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
import inspect
import json
import math
import time
from typing import Any, Callable, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.pricing import calculate_net_profit
from src.core.schemas import CompetitorListing, XboxGameData
from src.db.models import (
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.market_scanner._editions import extract_edition
from src.modules.market_scanner._http import RateLimitedHttpClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer, _build_search_query
from src.modules.market_scanner.repricer import plati_comp_cache_key
from src.modules.market_scanner.scanner_service import (
    compute_effective_funding_rate,
    is_panic_stopped,
    upsert_xbox_games,
)
from src.modules.market_scanner.store_inventory import (
    StoreOwnedIndex,
    load_live_store_owned_index,
)
from src.modules.market_scanner.xbox_catalog import (
    XboxCatalogClient,
    is_dlc_or_upgrade_title,
)
from src.modules.winner_finder.classifier import (
    FourLayerClassifier,
    GroqClassifierClient,
    load_classification_cache,
    save_classification_cache,
)
from src.modules.winner_finder.demand import (
    CompetitorSnapshotInput,
    compute_historical_demand_metrics,
    fetch_product_reviews_7d,
    record_competitor_snapshots,
)
from src.modules.winner_finder.discovery import PlatiFirstDiscovery
from src.modules.winner_finder.schemas import (
    ClassificationVerdict,
    DemandMetrics,
    DiscoveredCandidateCluster,
    DiscoveryStats,
    NearMissCandidate,
    PlatiRawListing,
    ProfitTier,
    WinnerCandidateEvaluation,
    WinnerFinderReport,
    WinnerMode,
)

_TWO_DP = Decimal("0.01")
DEFAULT_WINNER_UNDERCUT_USD = Decimal("0.05")


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _round2(val: Decimal) -> Decimal:
    return val.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _emit_progress(
    progress_cb: Optional[Callable[[str], None]],
    message: str,
) -> None:
    """Invoke optional progress callback safely without interrupting evaluation."""
    if progress_cb is None:
        return
    try:
        progress_cb(message)
    except Exception as exc:
        logger.debug("WinnerFinder progress_cb error: {}", exc)


def _detect_db_dialect(database_url: str) -> str:
    raw = (database_url or "").strip().lower()
    if raw.startswith("sqlite"):
        return "sqlite"
    if raw.startswith(("postgresql", "postgres://")):
        return "postgresql"
    return raw.split(":", 1)[0] or "unknown"


def resolve_effective_xbox_cost(
    game: XboxGameData,
    *,
    now: Optional[datetime] = None,
) -> tuple[Decimal, bool]:
    """
    Resolve effective Xbox US gift cost in USD.

    If a sale expires within ``SALE_EXPIRY_SHUTOFF_HOURS`` (or has already expired),
    falls back safely to ``us_list_price_usd`` so expiring flash sales cannot pass
    a profit gate using stale discount pricing.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    if game.is_on_sale and game.us_sale_price_usd is not None:
        end_utc = _ensure_utc(game.sale_end_at)
        shutoff_cutoff = now_utc + timedelta(hours=int(settings.SALE_EXPIRY_SHUTOFF_HOURS))
        if end_utc is not None and end_utc <= shutoff_cutoff:
            return _round2(game.us_list_price_usd), False
        return _round2(game.us_sale_price_usd), True
    return _round2(game.us_list_price_usd), False


def evaluate_profit_tier(
    *,
    suggested_sell_price_usd: Decimal,
    expected_net_profit_usd: Decimal,
    is_high_velocity: bool,
    mode: WinnerMode = "balanced",
    low_ticket_max_price_usd: Optional[Decimal] = None,
    low_ticket_min_profit_usd: Optional[Decimal] = None,
    standard_min_profit_usd: Optional[Decimal] = None,
) -> tuple[bool, ProfitTier, Decimal]:
    """
    Enforce Tiered Profit Gate (balanced vs rotation):
      - Impulse Tier (``< $20.00`` AND active DemandProof):
          balanced ``>= $1.25``, rotation ``>= $1.00`` (``tier_impulse_under_20``)
      - Tier A (``$20.00 - $29.99`` AND active demand ``is_high_velocity``):
          balanced ``>= $1.50``, rotation ``>= $1.25`` (``tier_a_under_30``)
      - Tier B (``$30.00 - $49.99`` AND active demand ``is_high_velocity``):
          balanced ``>= $1.75``, rotation ``>= $1.50`` (``tier_b_30_to_50``)
      - Tier C (``>= $50.00`` OR slow unproven demand):
          balanced ``>= MIN_NET_PROFIT_USD ($3.50)``, rotation ``>= $3.00`` (``tier_c_standard``)
    """
    is_rotation = str(mode).lower() == "rotation"
    impulse_max = settings.winner_impulse_max_price_decimal
    tier_a_max = settings.winner_tier_a_max_price_decimal
    max_low = (
        low_ticket_max_price_usd
        if low_ticket_max_price_usd is not None
        else settings.winner_low_ticket_max_price_decimal
    )
    min_impulse = (
        settings.winner_impulse_rotation_min_profit_decimal
        if is_rotation
        else settings.winner_impulse_balanced_min_profit_decimal
    )
    min_tier_a = (
        settings.winner_tier_a_rotation_min_profit_decimal
        if is_rotation
        else settings.winner_tier_a_balanced_min_profit_decimal
    )
    min_tier_b = (
        low_ticket_min_profit_usd
        if low_ticket_min_profit_usd is not None
        else (
            settings.winner_tier_b_rotation_min_profit_decimal
            if is_rotation
            else settings.winner_tier_b_balanced_min_profit_decimal
        )
    )
    min_tier_c = (
        standard_min_profit_usd
        if standard_min_profit_usd is not None
        else (
            settings.winner_tier_c_rotation_min_profit_decimal
            if is_rotation
            else settings.min_net_profit_decimal
        )
    )

    if is_high_velocity and suggested_sell_price_usd < impulse_max and suggested_sell_price_usd < max_low:
        return expected_net_profit_usd >= min_impulse, "tier_impulse_under_20", min_impulse
    if is_high_velocity and suggested_sell_price_usd < tier_a_max and suggested_sell_price_usd < max_low:
        return expected_net_profit_usd >= min_tier_a, "tier_a_under_30", min_tier_a
    if is_high_velocity and suggested_sell_price_usd < max_low:
        return expected_net_profit_usd >= min_tier_b, "tier_b_30_to_50", min_tier_b
    return expected_net_profit_usd >= min_tier_c, "tier_c_standard", min_tier_c


def score_winner_candidate(
    winner: WinnerCandidateEvaluation,
    *,
    now: Optional[datetime] = None,
) -> tuple[float, dict[str, float]]:
    """
    Compute transparent 0-100 composite ranking score for a Hard-Gate winner:
      - ``demand`` (0-35): 7d reviews + 24h sales delta + cumulative top-3 sales
      - ``profit_roi`` (0-30): net profit USD + ROI % on capital
      - ``competition`` (0-15): active market sweet spot (2-6 verified sellers)
      - ``stability`` (0-10): 7d competitor price stability
      - ``runway`` (0-10): evergreen list-price margin or long sale runway
      - ``evergreen_bonus`` (0-8): bonus for non-discounted full-price / pre-order titles
      - ``capital_velocity_bonus`` (0-10): ROI % x active velocity bonus
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    d = winner.demand

    reviews_pts = min(max(d.recent_reviews_7d, 0) / 10.0, 1.0) * 20.0
    delta_pts = min(max(d.sales_delta_24h or 0, 0) / 10.0, 1.0) * 10.0
    cum_pts = min(math.log10(max(d.cumulative_top3_sales, 0) + 1) / 3.0, 1.0) * 5.0
    demand_score = round(reviews_pts + delta_pts + cum_pts, 2)

    profit_pts = min(max(float(winner.expected_net_profit_usd), 0.0) / 15.0, 1.0) * 15.0
    roi_pts = min(max(float(winner.roi_pct), 0.0) / 40.0, 1.0) * 15.0
    profit_roi_score = round(profit_pts + roi_pts, 2)

    n_comp = len(winner.verified_competitors)
    if 2 <= n_comp <= 6:
        competition_score = 15.0
    elif n_comp == 1:
        competition_score = 11.0
    elif 7 <= n_comp <= 10:
        competition_score = round(14.0 - (n_comp - 6) * 1.0, 2)
    elif n_comp > 10:
        competition_score = round(max(3.0, 10.0 - (n_comp - 10) * 1.0), 2)
    else:
        competition_score = 0.0

    stability_score = round(max(0.0, min(1.0, d.price_stability_score)) * 10.0, 2)

    game = winner.xbox_game
    if not game.is_on_sale:
        runway_score = 10.0
        evergreen_bonus = 8.0
    else:
        evergreen_bonus = 0.0
        end_utc = _ensure_utc(game.sale_end_at)
        if end_utc is None:
            runway_score = 5.0
        else:
            hours_left = (end_utc - now_utc).total_seconds() / 3600.0
            if hours_left >= 72.0:
                runway_score = 9.0
            elif hours_left >= 24.0:
                runway_score = 6.0
            elif hours_left > 0.0:
                runway_score = 3.0
            else:
                runway_score = 0.0

    velocity_scalar = (
        max(0, d.recent_reviews_7d)
        + max(0, d.sales_delta_24h or 0) * 2
        + (max(0, d.cumulative_top3_sales) / 50.0)
    )
    roi_val = max(0.0, float(winner.roi_pct))
    capital_velocity_bonus = round(min(10.0, (roi_val * min(velocity_scalar, 5.0)) / 15.0), 2)

    max_comp_sales = max(int(getattr(d, "max_competitor_sales", 0) or 0), int(d.cumulative_top3_sales or 0))
    demand_velocity_score = round(
        min(
            10.0,
            min(max(d.recent_reviews_7d, 0), 15) / 15.0 * 5.5
            + min(max(d.sales_delta_24h or 0, 0), 10) / 10.0 * 2.5
            + min(math.log10(max_comp_sales + 1) / 3.0, 1.0) * 2.0,
        ),
        3,
    )
    sell_f = float(winner.suggested_sell_price_usd)
    if 0 < sell_f < 20.0:
        affordability_pts = 2.0
    elif sell_f < 35.0:
        affordability_pts = 1.2
    elif sell_f < 50.0:
        affordability_pts = 0.4
    else:
        affordability_pts = 0.0

    if 2 <= n_comp <= 6:
        comp_base = 8.0
    elif n_comp == 1:
        comp_base = 6.5
    elif 7 <= n_comp <= 10:
        comp_base = max(5.5, 7.5 - (n_comp - 6) * 0.4)
    elif n_comp > 10:
        comp_base = max(3.5, 5.5 - (n_comp - 10) * 0.4)
    else:
        comp_base = 0.0
    competitiveness_score = round(min(10.0, comp_base + affordability_pts), 3)
    daily_turnover_score = round(demand_velocity_score * competitiveness_score, 2)

    total = round(
        min(
            100.0,
            daily_turnover_score * 0.72
            + profit_roi_score * 0.55
            + stability_score * 0.50
            + runway_score * 0.40
            + evergreen_bonus * 0.25,
        ),
        2,
    )
    breakdown = {
        "daily_turnover": daily_turnover_score,
        "demand_velocity": demand_velocity_score,
        "competitiveness": competitiveness_score,
        "demand": demand_score,
        "profit_roi": profit_roi_score,
        "competition": competition_score,
        "stability": stability_score,
        "runway": runway_score,
        "evergreen_bonus": evergreen_bonus,
        "capital_velocity_bonus": capital_velocity_bonus,
    }
    return total, breakdown


def rank_winners(
    winners: Sequence[WinnerCandidateEvaluation],
    *,
    now: Optional[datetime] = None,
) -> list[WinnerCandidateEvaluation]:
    """Score and sort eligible Hard-Gate winners descending by composite rank score."""
    scored: list[WinnerCandidateEvaluation] = []
    for item in winners:
        score, breakdown = score_winner_candidate(item, now=now)
        scored.append(
            item.model_copy(
                update={"rank_score": score, "score_breakdown": breakdown}
            )
        )
    scored.sort(
        key=lambda w: (
            float((w.score_breakdown or {}).get("daily_turnover", w.rank_score)),
            w.rank_score,
            w.expected_net_profit_usd,
            w.demand.recent_reviews_7d,
        ),
        reverse=True,
    )
    return scored


async def _upsert_winner_comp_cache(
    session: AsyncSession,
    *,
    xbox_product_id: str,
    discovery_meta: dict[str, Any],
    verified_competitors: Sequence[CompetitorListing],
    excluded_pids: Sequence[int],
    game_title: str,
    edition: Optional[str],
    now_utc: datetime,
) -> None:
    """
    Persist ``SystemSetting('PLATI_COMP_CACHE:{xbox_product_id}')`` including
    ``id_cb``, ``id_cs``, verified ``competitor_pids``, AND ``excluded_pids``
    so Phase 4 Repricer inherits pinned intelligence automatically.
    """
    pid_clean = xbox_product_id.strip().upper()
    if not pid_clean:
        return

    raw_cb = discovery_meta.get("id_cb")
    id_cb = int(raw_cb) if isinstance(raw_cb, int) and raw_cb > 0 else None
    raw_cs = discovery_meta.get("id_cs") or []
    id_cs = [int(x) for x in raw_cs if isinstance(x, int) and x > 0][:6]
    cataloguer_q = (
        str(discovery_meta.get("cataloguer_q") or _build_search_query(game_title)).strip()
    )
    ed_str = str(edition or discovery_meta.get("edition") or "Standard").strip()
    comp_pids = [int(c.product_id) for c in verified_competitors[:10] if c.product_id > 0]
    excl_pids = list(dict.fromkeys(int(pid) for pid in excluded_pids if int(pid) > 0))[:25]

    payload = {
        "id_cb": id_cb,
        "id_cs": id_cs,
        "cataloguer_q": cataloguer_q,
        "edition": ed_str,
        "competitor_pids": comp_pids,
        "excluded_pids": excl_pids,
        "ts": now_utc.isoformat(),
    }
    key = plati_comp_cache_key(pid_clean)
    serialized = json.dumps(payload, separators=(",", ":"))
    existing = await session.get(SystemSetting, key)
    if existing is None:
        session.add(SystemSetting(key=key, value=serialized))
    else:
        existing.value = serialized


def _format_near_miss_reason(ev: WinnerCandidateEvaluation) -> str:
    raw = str(ev.gate_failure_reason or "").strip()
    if raw.startswith("gate3_unproven_demand"):
        return "unproven demand (0 rev7d & low sales)"
    if "gate4_profit_below_" in raw:
        req = ev.required_profit_usd
        if req is not None:
            return f"profit ${ev.expected_net_profit_usd:.2f} < ${req:.2f}"
        return f"profit ${ev.expected_net_profit_usd:.2f} below tier"
    if raw == "gate2_no_verified_key_competitors":
        return "no verified 25-digit competitor"
    if raw.startswith("gate6_cost_exceeds_max_account_balance"):
        return "cost > max_account_balance"
    if raw in ("gate5_already_in_live_store", "gate5_already_listed_in_digiseller"):
        return "already in store"
    if raw.startswith("gate5_"):
        return raw.removeprefix("gate5_").replace("_", " ")
    return raw or "rejected"


def build_top_near_misses(
    rejected_candidates: Sequence[WinnerCandidateEvaluation],
    *,
    limit: int = 10,
) -> list[NearMissCandidate]:
    """Select Top-N highest-profit rejected candidates for diagnostic visibility."""
    ordered = sorted(
        rejected_candidates,
        key=lambda ev: (
            1 if ev.verified_competitors else 0,
            ev.expected_net_profit_usd,
            ev.demand.recent_reviews_7d,
            ev.demand.cumulative_top3_sales,
        ),
        reverse=True,
    )
    items: list[NearMissCandidate] = []
    for ev in ordered[: max(1, int(limit))]:
        has_price = bool(ev.verified_competitors and ev.suggested_sell_price_usd > Decimal("0.00"))
        req = ev.required_profit_usd
        profit_gap = (
            _round2(req - ev.expected_net_profit_usd)
            if (has_price and req is not None)
            else None
        )
        items.append(
            NearMissCandidate(
                xbox_product_id=ev.xbox_game.product_id,
                title=ev.xbox_game.title,
                edition=ev.xbox_game.edition or "Standard",
                xbox_cost_usd=ev.xbox_cost_usd,
                suggested_sell_price_usd=ev.suggested_sell_price_usd if has_price else None,
                expected_net_profit_usd=ev.expected_net_profit_usd if has_price else None,
                required_profit_usd=req,
                profit_gap_usd=profit_gap,
                rejection_reason=_format_near_miss_reason(ev),
                is_on_sale=bool(ev.xbox_game.is_on_sale),
                verified_competitors_count=len(ev.verified_competitors),
                reviews_7d=ev.demand.recent_reviews_7d,
                top3_sales=ev.demand.cumulative_top3_sales,
            )
        )
    return items


class WinnerFinderEngine:
    """Orchestrates discovery, 4-layer classification, demand velocity, gates, and ranking."""

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        discovery: Optional[PlatiFirstDiscovery] = None,
        classifier: Optional[FourLayerClassifier] = None,
        digiseller_client: Optional[Any] = None,
        use_llm: bool = True,
        undercut_usd: Decimal = DEFAULT_WINNER_UNDERCUT_USD,
        reviews_probe_top_n: int = 3,
        mode: WinnerMode = "balanced",
    ) -> None:
        self._http = httpx_client
        self._rate_http = RateLimitedHttpClient(
            httpx_client,
            max_concurrency=3,
            min_delay_s=0.15,
            max_retries=1,
            base_backoff_s=0.4,
            timeout_s=12.0,
        )
        self._discovery = discovery or PlatiFirstDiscovery(httpx_client)
        self._digiseller_client = digiseller_client
        if classifier is not None:
            self._classifier = classifier
        else:
            llm_client = GroqClassifierClient(httpx_client) if use_llm else None
            self._classifier = FourLayerClassifier(llm_client=llm_client, use_llm=use_llm)
        self._undercut_usd = max(Decimal("0.00"), _round2(Decimal(str(undercut_usd))))
        self._reviews_probe_top_n = max(1, int(reviews_probe_top_n))
        self._mode: WinnerMode = "rotation" if str(mode).lower() == "rotation" else "balanced"

    async def evaluate_cluster(
        self,
        cluster: DiscoveredCandidateCluster,
        *,
        session: Optional[AsyncSession],
        accounts: Sequence[MSAccount],
        active_listing_pids: set[str],
        skip_opp_pids: set[str],
        pending_opp_by_pid: dict[str, MarketOpportunity],
        review_cache: dict[tuple[int, int], tuple[int, Optional[datetime]]],
        now_utc: datetime,
        store_index: Optional[StoreOwnedIndex] = None,
        mode: Optional[WinnerMode] = None,
        classification_cache: Optional[dict[str, dict[str, Any]]] = None,
    ) -> Optional[WinnerCandidateEvaluation]:
        game = cluster.xbox_game
        if game is None:
            return None

        target_edition = game.edition or cluster.edition or extract_edition(game.title)
        xbox_cost_usd, sale_active_and_safe = resolve_effective_xbox_cost(game, now=now_utc)
        effective_rate = compute_effective_funding_rate(accounts, xbox_cost_usd, now=now_utc)
        early_meta = {
            "id_cb": cluster.id_cb,
            "id_cs": list(cluster.id_cs),
            "cataloguer_q": cluster.cataloguer_q,
            "edition": target_edition,
        }
        if is_dlc_or_upgrade_title(game.title):
            return WinnerCandidateEvaluation(
                xbox_game=game,
                xbox_cost_usd=xbox_cost_usd,
                effective_funding_rate=effective_rate,
                suggested_sell_price_usd=Decimal("0.00"),
                expected_net_profit_usd=Decimal("0.00"),
                roi_pct=Decimal("0.00"),
                profit_tier="tier_c_standard",
                is_eligible=False,
                gate_failure_reason="gate1_non_game_dlc_or_upgrade",
                verified_competitors=[],
                excluded_competitor_pids=[],
                rejected_verdicts=[],
                all_verdicts=[],
                demand=DemandMetrics(),
                discovery_meta=early_meta,
                llm_calls_made=0,
            )

        # Classify all collected Plati competitor listings for this game across Layers 1-4
        classify_kwargs: dict[str, Any] = {
            "xbox_title": game.title,
            "target_edition": target_edition,
            "xbox_us_effective_price": xbox_cost_usd,
            "listings": cluster.competitor_listings,
        }
        try:
            batch_params = inspect.signature(self._classifier.classify_batch).parameters
            if "classification_cache" in batch_params:
                classify_kwargs["classification_cache"] = classification_cache
            if "now_utc" in batch_params:
                classify_kwargs["now_utc"] = now_utc
        except (TypeError, ValueError):
            pass
        verdicts = await self._classifier.classify_batch(**classify_kwargs)

        by_pid: dict[int, PlatiRawListing] = {
            item.product_id: item for item in cluster.competitor_listings
        }
        verdict_by_pid: dict[int, ClassificationVerdict] = {v.product_id: v for v in verdicts}

        verified_raw: list[PlatiRawListing] = []
        rejected_verdicts: list[ClassificationVerdict] = []
        excluded_pids: list[int] = []
        llm_calls_made = sum(1 for v in verdicts if v.llm_invoked)

        for v in verdicts:
            if v.passed and v.delivery_type == "key_25digit":
                raw = by_pid.get(v.product_id)
                if raw is not None:
                    verified_raw.append(raw)
            else:
                rejected_verdicts.append(v)
                excluded_pids.append(v.product_id)

        verified_raw.sort(key=lambda item: (item.price_usd, -max(0, item.sales_count)))

        # Gate checks for DB + live storefront exclusion (Gate 5)
        db_skip_reason: Optional[str] = None
        if game.product_id in active_listing_pids:
            db_skip_reason = "already_listed_in_digiseller"
        elif store_index is not None and store_index.is_game_owned(
            xbox_product_id=game.product_id,
            title=game.title,
            edition=target_edition,
            competitor_pids=[item.product_id for item in cluster.competitor_listings],
        ):
            db_skip_reason = "already_in_live_store"
        elif game.product_id in skip_opp_pids:
            db_skip_reason = "ignored_or_already_approved_or_published"

        # Probe live /api/reviews ONLY for top finalist verified competitors (up to top_n)
        per_prod_reviews_7d: dict[int, int] = {}
        per_prod_latest_review: dict[int, datetime] = {}
        if db_skip_reason is None and verified_raw:
            probe_targets = verified_raw[: self._reviews_probe_top_n]
            for comp in probe_targets:
                if not comp.seller_id:
                    per_prod_reviews_7d[comp.product_id] = 0
                    continue
                ckey = (int(comp.seller_id), int(comp.product_id))
                if ckey not in review_cache:
                    review_cache[ckey] = await fetch_product_reviews_7d(
                        self._rate_http,
                        product_id=comp.product_id,
                        seller_id=comp.seller_id,
                        now=now_utc,
                    )
                rev_cnt, rev_latest = review_cache[ckey]
                per_prod_reviews_7d[comp.product_id] = rev_cnt
                if rev_latest is not None:
                    per_prod_latest_review[comp.product_id] = rev_latest

        # Build CompetitorSnapshotInput for EVERY evaluated competitor (verified + rejected)
        snapshots: list[CompetitorSnapshotInput] = []
        verified_snapshots: list[CompetitorSnapshotInput] = []
        for raw in cluster.competitor_listings:
            v = verdict_by_pid.get(raw.product_id)
            delivery_type = v.delivery_type if v is not None else "unknown"
            rev_7d = per_prod_reviews_7d.get(raw.product_id)
            snap = CompetitorSnapshotInput(
                xbox_product_id=game.product_id,
                plati_product_id=raw.product_id,
                seller_id=raw.seller_id,
                seller_name=raw.seller_name,
                title=raw.title,
                edition=extract_edition(raw.title),
                delivery_type=delivery_type,
                price_usd=raw.price_usd,
                sales_count=max(0, raw.sales_count),
                sales_hidden=raw.sales_hidden,
                recent_reviews_7d=rev_7d,
                in_stock=raw.in_stock,
                category_facet_id=raw.category_facet_id,
            )
            snapshots.append(snap)
            if v is not None and v.passed and v.delivery_type == "key_25digit":
                verified_snapshots.append(snap)

        demand_metrics = await compute_historical_demand_metrics(
            session,
            xbox_product_id=game.product_id,
            verified_snapshots=verified_snapshots,
            per_product_reviews_7d=per_prod_reviews_7d,
            per_product_latest_review_at=per_prod_latest_review,
            now=now_utc,
        )

        # Persist CompetitorPriceHistory snapshots AFTER computing prior 24h delta
        if session is not None and snapshots:
            await record_competitor_snapshots(session, snapshots, observed_at=now_utc)

        verified_competitors = [
            CompetitorListing(
                product_id=raw.product_id,
                title=raw.title,
                price_usd=raw.price_usd,
                sales_count=-1 if raw.sales_hidden else raw.sales_count,
                positive_reviews=raw.positive_reviews,
                seller_name=raw.seller_name,
                seller_id=raw.seller_id,
                category_id=raw.category_id,
                section_id=raw.section_id,
                edition=extract_edition(raw.title),
            )
            for raw in verified_raw
        ]

        discovery_meta = {
            "id_cb": cluster.id_cb,
            "id_cs": list(cluster.id_cs),
            "cataloguer_q": cluster.cataloguer_q,
            "edition": target_edition,
        }

        # Gate 1 / Gate 5 / Gate 2 checks
        if not game.is_giftable or xbox_cost_usd <= Decimal("0.00"):
            return WinnerCandidateEvaluation(
                xbox_game=game,
                xbox_cost_usd=xbox_cost_usd,
                effective_funding_rate=effective_rate,
                suggested_sell_price_usd=Decimal("0.00"),
                expected_net_profit_usd=Decimal("0.00"),
                roi_pct=Decimal("0.00"),
                profit_tier="standard_350",
                is_eligible=False,
                gate_failure_reason="gate1_non_giftable_or_invalid_xbox_price",
                verified_competitors=verified_competitors,
                excluded_competitor_pids=excluded_pids,
                rejected_verdicts=rejected_verdicts,
                all_verdicts=verdicts,
                demand=demand_metrics,
                discovery_meta=discovery_meta,
                llm_calls_made=llm_calls_made,
            )

        resolved_mode: WinnerMode = (
            "rotation" if str(mode or self._mode).lower() == "rotation" else "balanced"
        )
        active_account_balances = [
            _round2(Decimal(str(acc.balance_usd)))
            for acc in accounts
            if str(getattr(getattr(acc, "status", None), "value", getattr(acc, "status", ""))).lower()
            == "active"
        ]
        max_account_balance: Optional[Decimal] = (
            max(active_account_balances) if active_account_balances else None
        )

        if db_skip_reason is not None:
            skip_sell = Decimal("0.00")
            skip_profit = Decimal("0.00")
            skip_roi = Decimal("0.00")
            skip_tier: ProfitTier = "tier_c_standard"
            skip_req_profit: Optional[Decimal] = None
            if verified_competitors:
                skip_sell = _round2(
                    max(Decimal("0.01"), verified_competitors[0].price_usd - self._undercut_usd)
                )
                skip_profit = calculate_net_profit(
                    sell_price_usd=skip_sell,
                    xbox_us_price_usd=xbox_cost_usd,
                    funding_rate=effective_rate,
                    total_fee_pct=settings.total_fee_decimal,
                )
                cap_cost = _round2(xbox_cost_usd * effective_rate)
                if cap_cost > Decimal("0.00"):
                    skip_roi = _round2((skip_profit / cap_cost) * Decimal("100"))
                _, skip_tier, skip_req_profit = evaluate_profit_tier(
                    suggested_sell_price_usd=skip_sell,
                    expected_net_profit_usd=skip_profit,
                    is_high_velocity=demand_metrics.is_high_velocity,
                    mode=resolved_mode,
                )
            return WinnerCandidateEvaluation(
                xbox_game=game,
                xbox_cost_usd=xbox_cost_usd,
                effective_funding_rate=effective_rate,
                suggested_sell_price_usd=skip_sell,
                expected_net_profit_usd=skip_profit,
                roi_pct=skip_roi,
                profit_tier=skip_tier,
                required_profit_usd=skip_req_profit,
                mode=resolved_mode,
                is_eligible=False,
                gate_failure_reason=f"gate5_{db_skip_reason}",
                verified_competitors=verified_competitors,
                excluded_competitor_pids=excluded_pids,
                rejected_verdicts=rejected_verdicts,
                all_verdicts=verdicts,
                demand=demand_metrics,
                discovery_meta=discovery_meta,
                llm_calls_made=llm_calls_made,
            )

        if not verified_competitors:
            return WinnerCandidateEvaluation(
                xbox_game=game,
                xbox_cost_usd=xbox_cost_usd,
                effective_funding_rate=effective_rate,
                suggested_sell_price_usd=Decimal("0.00"),
                expected_net_profit_usd=Decimal("0.00"),
                roi_pct=Decimal("0.00"),
                profit_tier="tier_c_standard",
                required_profit_usd=None,
                mode=resolved_mode,
                is_eligible=False,
                gate_failure_reason="gate2_no_verified_key_competitors",
                verified_competitors=[],
                excluded_competitor_pids=excluded_pids,
                rejected_verdicts=rejected_verdicts,
                all_verdicts=verdicts,
                demand=demand_metrics,
                discovery_meta=discovery_meta,
                llm_calls_made=llm_calls_made,
            )

        # Gate 3: Financial math strictly via LOCKED src/core/pricing.py
        cheapest = verified_competitors[0]
        suggested_sell = _round2(max(Decimal("0.01"), cheapest.price_usd - self._undercut_usd))
        expected_profit = calculate_net_profit(
            sell_price_usd=suggested_sell,
            xbox_us_price_usd=xbox_cost_usd,
            funding_rate=effective_rate,
            total_fee_pct=settings.total_fee_decimal,
        )
        capital_cost = _round2(xbox_cost_usd * effective_rate)
        roi_pct = (
            _round2((expected_profit / capital_cost) * Decimal("100"))
            if capital_cost > Decimal("0.00")
            else Decimal("0.00")
        )

        # Gate 4: Tiered Profit Gate + Account Coverage Balance Check
        passes_profit, profit_tier, required_profit = evaluate_profit_tier(
            suggested_sell_price_usd=suggested_sell,
            expected_net_profit_usd=expected_profit,
            is_high_velocity=demand_metrics.is_high_velocity,
            mode=resolved_mode,
        )
        gate_failure: Optional[str] = None
        is_eligible = passes_profit
        if not demand_metrics.demand_proof_passed:
            is_eligible = False
            gate_failure = (
                f"gate3_unproven_demand "
                f"(rev7d={demand_metrics.recent_reviews_7d}, "
                f"top3_sales={demand_metrics.cumulative_top3_sales}, "
                f"max_sales={demand_metrics.max_competitor_sales})"
            )
        elif max_account_balance is not None and xbox_cost_usd > max_account_balance:
            is_eligible = False
            gate_failure = (
                f"gate6_cost_exceeds_max_account_balance "
                f"(${xbox_cost_usd:.2f} > ${max_account_balance:.2f})"
            )
        elif not passes_profit:
            gate_failure = (
                f"gate4_profit_below_{profit_tier} "
                f"(${expected_profit:.2f} < ${required_profit:.2f})"
            )

        # Keep game copy aligned with safe effective sale flag if sale was expiring
        eval_game = game
        if game.is_on_sale and not sale_active_and_safe:
            eval_game = game.model_copy(update={"is_on_sale": False, "us_sale_price_usd": None})

        evaluation = WinnerCandidateEvaluation(
            xbox_game=eval_game,
            xbox_cost_usd=xbox_cost_usd,
            effective_funding_rate=effective_rate,
            suggested_sell_price_usd=suggested_sell,
            expected_net_profit_usd=expected_profit,
            roi_pct=roi_pct,
            profit_tier=profit_tier,
            required_profit_usd=required_profit,
            mode=resolved_mode,
            is_eligible=is_eligible,
            gate_failure_reason=gate_failure,
            verified_competitors=verified_competitors,
            excluded_competitor_pids=excluded_pids,
            rejected_verdicts=rejected_verdicts,
            all_verdicts=verdicts,
            demand=demand_metrics,
            discovery_meta=discovery_meta,
            llm_calls_made=llm_calls_made,
        )

        # Stage qualifying winners to MarketOpportunity(status="pending_approval") & PLATI_COMP_CACHE
        if is_eligible and session is not None:
            await upsert_xbox_games(session, [eval_game], now=now_utc)
            pending_opp = pending_opp_by_pid.get(eval_game.product_id)
            total_sales_sum = sum(max(0, c.sales_count) for c in verified_competitors)
            if pending_opp is None:
                opp = MarketOpportunity(
                    xbox_product_id=eval_game.product_id,
                    lowest_plati_key_price_usd=float(cheapest.price_usd),
                    competitor_product_id=str(cheapest.product_id),
                    competitor_sales_count=total_sales_sum,
                    suggested_sell_price_usd=float(suggested_sell),
                    expected_net_profit_usd=float(expected_profit),
                    effective_funding_rate=float(effective_rate),
                    status=OpportunityStatus.pending_approval.value,
                )
                session.add(opp)
                await session.flush()
                evaluation.opportunity_id = opp.id
                pending_opp_by_pid[eval_game.product_id] = opp
            else:
                pending_opp.lowest_plati_key_price_usd = float(cheapest.price_usd)
                pending_opp.competitor_product_id = str(cheapest.product_id)
                pending_opp.competitor_sales_count = total_sales_sum
                pending_opp.suggested_sell_price_usd = float(suggested_sell)
                pending_opp.expected_net_profit_usd = float(expected_profit)
                pending_opp.effective_funding_rate = float(effective_rate)
                await session.flush()
                evaluation.opportunity_id = pending_opp.id

            await _upsert_winner_comp_cache(
                session,
                xbox_product_id=eval_game.product_id,
                discovery_meta=discovery_meta,
                verified_competitors=verified_competitors,
                excluded_pids=excluded_pids,
                game_title=eval_game.title,
                edition=target_edition,
                now_utc=now_utc,
            )

        return evaluation

    async def run(
        self,
        session: Optional[AsyncSession],
        *,
        max_candidates: Optional[int] = None,
        seed_sellers: Optional[Sequence[str]] = None,
        digiseller_client: Optional[Any] = None,
        fetch_live_store: bool = True,
        mode: Optional[WinnerMode] = None,
        now: Optional[datetime] = None,
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> WinnerFinderReport:
        """
        Execute the full read-only discovery + DB staging Winner Finder pipeline.
        Never publishes listings or modifies prices on Digiseller.
        """
        wall_start = time.monotonic()
        started_at = _ensure_utc(now) or datetime.now(tz=timezone.utc)
        active_mode: WinnerMode = (
            "rotation" if str(mode or self._mode).lower() == "rotation" else "balanced"
        )
        db_dialect = _detect_db_dialect(settings.DATABASE_URL)
        resolved_max_candidates = max(
            1,
            int(
                max_candidates
                if max_candidates is not None
                else settings.WINNER_DEFAULT_MAX_CANDIDATES
            ),
        )

        if session is not None and await is_panic_stopped(session):
            logger.warning("PANIC_STOP is active — aborting Winner Finder run")
            _emit_progress(progress_cb, "[1/4] PANIC_STOP active — scan aborted.")
            finished_at = datetime.now(tz=timezone.utc)
            return WinnerFinderReport(
                started_at=started_at,
                finished_at=finished_at,
                elapsed_seconds=round((finished_at - started_at).total_seconds(), 2),
                dry_run=bool(settings.DRY_RUN),
                mode=active_mode,
                panic_stopped=True,
                database_dialect=db_dialect,
            )

        _emit_progress(
            progress_cb,
            "[1/4] Fetching own live store listings to exclude...",
        )
        resolved_digi = digiseller_client if digiseller_client is not None else self._digiseller_client
        store_index = await load_live_store_owned_index(
            session,
            http_client=self._http if fetch_live_store else None,
            digiseller_client=resolved_digi if fetch_live_store else None,
            allow_mock_http=True,
        )
        owned_excluded_count = len(store_index.owned_title_keys) or len(store_index.active_xbox_pids)
        _emit_progress(
            progress_cb,
            f"[1/4] Fetching own live store listings to exclude... -> {owned_excluded_count} owned titles excluded",
        )

        phase2_emitted = False

        def _disc_progress(message: str) -> None:
            nonlocal phase2_emitted
            if "[2/4]" in message:
                phase2_emitted = True
            _emit_progress(progress_cb, message)

        disc_kwargs: dict[str, Any] = {
            "session": session,
            "max_candidates": resolved_max_candidates,
            "seed_sellers": seed_sellers,
        }
        try:
            sig = inspect.signature(self._discovery.discover_candidates)
            accepts_kwargs = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
            if accepts_kwargs or "excluded_xbox_pids" in sig.parameters:
                disc_kwargs["excluded_xbox_pids"] = set(store_index.active_xbox_pids)
            if accepts_kwargs or "owned_store_title_keys" in sig.parameters:
                disc_kwargs["owned_store_title_keys"] = set(store_index.owned_title_keys)
            if progress_cb is not None and (accepts_kwargs or "progress_cb" in sig.parameters):
                disc_kwargs["progress_cb"] = _disc_progress
        except (TypeError, ValueError):
            pass

        clusters, discovery_stats = await self._discovery.discover_candidates(**disc_kwargs)
        if progress_cb is not None and not phase2_emitted:
            clusters_formed = getattr(discovery_stats, "clusters_formed", 0) or len(clusters)
            _emit_progress(
                progress_cb,
                f"[2/4] Discovering candidates (Cataloguer + Seller Spy + Xbox Deals)... -> {clusters_formed} unique clusters",
            )

        accounts: list[MSAccount] = []
        active_listing_pids: set[str] = set(store_index.active_xbox_pids)
        skip_opp_pids: set[str] = set()
        pending_opp_by_pid: dict[str, MarketOpportunity] = {}

        if session is not None:
            accounts = list(
                (
                    await session.scalars(
                        select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                    )
                ).all()
            )
            matched_pids = [
                c.xbox_game.product_id for c in clusters if c.xbox_game is not None
            ]
            if matched_pids:
                active_listing_pids |= set(
                    (
                        await session.scalars(
                            select(DigisellerListing.xbox_product_id).where(
                                DigisellerListing.xbox_product_id.in_(matched_pids),
                                DigisellerListing.is_active.is_(True),
                            )
                        )
                    ).all()
                )
                opp_rows = (
                    await session.scalars(
                        select(MarketOpportunity).where(
                            MarketOpportunity.xbox_product_id.in_(matched_pids)
                        )
                    )
                ).all()
                for opp in opp_rows:
                    if opp.status in (
                        OpportunityStatus.published.value,
                        OpportunityStatus.approved.value,
                    ):
                        skip_opp_pids.add(opp.xbox_product_id)
                    elif opp.status == OpportunityStatus.ignored_until.value:
                        ign_dt = _ensure_utc(opp.ignored_until)
                        if ign_dt is not None and ign_dt > started_at:
                            skip_opp_pids.add(opp.xbox_product_id)
                    elif opp.status == OpportunityStatus.pending_approval.value:
                        pending_opp_by_pid[opp.xbox_product_id] = opp

        raw_winners: list[WinnerCandidateEvaluation] = []
        rejected_candidates: list[WinnerCandidateEvaluation] = []
        errors: list[str] = []
        review_cache: dict[tuple[int, int], tuple[int, Optional[datetime]]] = {}
        classification_cache = await load_classification_cache(session, now_utc=started_at)

        total_classified = 0
        total_rejected_comps = 0
        rejection_counts: dict[str, int] = {}
        llm_calls_total = 0

        gate5_store_owned_excluded = 0
        eval_skipped_errors = 0
        evaluable_clusters = [c for c in clusters if c.xbox_game is not None]
        total_evaluable = len(evaluable_clusters)

        for idx, cluster in enumerate(evaluable_clusters, start=1):
            game = cluster.xbox_game
            assert game is not None
            title_label = game.title or cluster.canonical_title
            edition_label = game.edition or cluster.edition or "Standard"
            try:
                eval_kwargs: dict[str, Any] = {
                    "session": session,
                    "accounts": accounts,
                    "active_listing_pids": active_listing_pids,
                    "skip_opp_pids": skip_opp_pids,
                    "pending_opp_by_pid": pending_opp_by_pid,
                    "review_cache": review_cache,
                    "now_utc": started_at,
                    "store_index": store_index,
                    "mode": active_mode,
                }
                try:
                    if "classification_cache" in inspect.signature(self.evaluate_cluster).parameters:
                        eval_kwargs["classification_cache"] = classification_cache
                except (TypeError, ValueError):
                    pass
                ev = await self.evaluate_cluster(cluster, **eval_kwargs)
            except Exception as exc:
                eval_skipped_errors += 1
                logger.warning(
                    "Skipping candidate {!r} ({}) during evaluation: {}",
                    title_label,
                    edition_label,
                    exc,
                )
                errors.append(f"{cluster.canonical_title}: {exc}")
                _emit_progress(
                    progress_cb,
                    f"[3/4] Checking [{idx}/{total_evaluable}] {title_label} ({edition_label}) ... skip (error: {exc})",
                )
                continue

            if ev is None:
                _emit_progress(
                    progress_cb,
                    f"[3/4] Checking [{idx}/{total_evaluable}] {title_label} ({edition_label}) ... skip (empty_evaluation)",
                )
                continue
            if ev.gate_failure_reason == "gate5_already_in_live_store":
                gate5_store_owned_excluded += 1

            total_classified += len(ev.all_verdicts)
            total_rejected_comps += len(ev.rejected_verdicts)
            llm_calls_total += ev.llm_calls_made
            for rv in ev.rejected_verdicts:
                key = rv.delivery_type if rv.delivery_type != "unknown" else (rv.rejection_reason or "unknown")
                rejection_counts[key] = rejection_counts.get(key, 0) + 1

            if ev.is_eligible:
                raw_winners.append(ev)
                _emit_progress(
                    progress_cb,
                    f"[3/4] Checking [{idx}/{total_evaluable}] {title_label} ({edition_label}) ... WINNER! (+${ev.expected_net_profit_usd:.2f})",
                )
            else:
                rejected_candidates.append(ev)
                reason = ev.gate_failure_reason or "ineligible"
                _emit_progress(
                    progress_cb,
                    f"[3/4] Checking [{idx}/{total_evaluable}] {title_label} ({edition_label}) ... skip ({reason})",
                )

        if gate5_store_owned_excluded > 0:
            discovery_stats.store_owned_excluded_count += gate5_store_owned_excluded

        if session is not None:
            await save_classification_cache(
                session,
                classification_cache,
                now_utc=started_at,
            )
            await session.commit()

        ranked_winners = rank_winners(raw_winners, now=started_at)
        near_misses = build_top_near_misses(rejected_candidates, limit=10)
        finished_at = datetime.now(tz=timezone.utc)
        elapsed = round(max(0.0, (finished_at - started_at).total_seconds()), 2)
        wall_elapsed = max(0.0, time.monotonic() - wall_start)
        total_skipped_errors = int(getattr(discovery_stats, "skipped_errors", 0) or 0) + eval_skipped_errors

        _emit_progress(
            progress_cb,
            f"[4/4] Completed in {wall_elapsed:.1f}s | Mode={active_mode} | Winners: {len(ranked_winners)} | Anomalies filtered: {total_rejected_comps} | Groq calls: {llm_calls_total}",
        )

        return WinnerFinderReport(
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=elapsed,
            dry_run=bool(settings.DRY_RUN),
            mode=active_mode,
            panic_stopped=False,
            database_dialect=db_dialect,
            discovery_stats=discovery_stats,
            evaluations_total=len(ranked_winners) + len(rejected_candidates),
            winners=ranked_winners,
            rejected_candidates=rejected_candidates,
            near_misses=near_misses,
            total_competitors_classified=total_classified,
            total_competitors_rejected=total_rejected_comps,
            rejection_counts_by_type=rejection_counts,
            llm_calls_total=llm_calls_total,
            skipped_errors=total_skipped_errors,
            errors=errors,
        )


async def run_winner_finder(
    session: Optional[AsyncSession],
    httpx_client: httpx.AsyncClient,
    *,
    max_candidates: Optional[int] = None,
    use_llm: bool = True,
    undercut_usd: Decimal = DEFAULT_WINNER_UNDERCUT_USD,
    seed_sellers: Optional[Sequence[str]] = None,
    digiseller_client: Optional[Any] = None,
    mode: WinnerMode = "balanced",
    now: Optional[datetime] = None,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> WinnerFinderReport:
    """Convenience entrypoint running ``WinnerFinderEngine`` end-to-end."""
    engine = WinnerFinderEngine(
        httpx_client,
        digiseller_client=digiseller_client,
        use_llm=use_llm,
        undercut_usd=undercut_usd,
        mode=mode,
    )
    return await engine.run(
        session,
        max_candidates=max_candidates,
        seed_sellers=seed_sellers,
        digiseller_client=digiseller_client,
        mode=mode,
        now=now,
        progress_cb=progress_cb,
    )
