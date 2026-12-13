"""
src/modules/winner_finder/schemas.py
====================================
Pydantic v2 data contracts for the Phase 3 Plati-First Winner Finder engine.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

from src.core.schemas import CompetitorListing, XboxGameData

DeliveryType = Literal[
    "key_25digit",
    "account",
    "activation",
    "dlc",
    "service_or_bot",
    "unknown",
]

WinnerMode = Literal["balanced", "rotation"]

ProfitTier = Literal[
    "tier_impulse_under_20",
    "tier_a_under_30",
    "tier_b_30_to_50",
    "tier_c_standard",
    "high_velocity_under_50",
    "standard_350",
]


class LLMClassificationResult(BaseModel):
    """Strict schema enforced on Groq / OpenAI-compatible JSON fallback outputs."""

    product_match: bool
    edition_match: bool
    platform_match: bool
    region_match: bool
    delivery_type: DeliveryType
    confidence: float = Field(ge=0.0, le=1.0)
    rejection_reason: str = ""


class PlatiRawListing(BaseModel):
    """Raw Plati/Digiseller listing collected across Sources A, B, and C."""

    product_id: int
    title: str
    alt_titles: list[str] = Field(default_factory=list)
    price_usd: Decimal
    seller_id: Optional[int] = None
    seller_name: str = ""
    sales_count: int = 0
    sales_hidden: bool = False
    month_sales: int = 0
    positive_reviews: int = 0
    in_stock: bool = True
    category_id: Optional[int] = None
    section_id: Optional[int] = None
    category_facet_id: Optional[int] = None
    facet_label: Optional[str] = None
    id_cb: Optional[int] = None
    from_xbox_code_facet: bool = False
    description: str = ""
    options: Any = None
    options_text: str = ""
    sources: list[str] = Field(default_factory=list)


class DiscoveredCandidateCluster(BaseModel):
    """Normalized Plati-First candidate cluster keyed by canonical (base_title, edition)."""

    cluster_key: str
    canonical_title: str
    edition: str = "Standard"
    xbox_game: Optional[XboxGameData] = None
    seed_listings: list[PlatiRawListing] = Field(default_factory=list)
    competitor_listings: list[PlatiRawListing] = Field(default_factory=list)
    id_cb: Optional[int] = None
    id_cs: list[int] = Field(default_factory=list)
    cataloguer_q: str = ""
    discovered_via: list[str] = Field(default_factory=list)
    popularity_signal: int = 0


class ClassificationVerdict(BaseModel):
    """Audit verdict produced by the 4-layer classifier for one Plati listing."""

    product_id: int
    title: str
    seller_name: str = ""
    seller_id: Optional[int] = None
    price_usd: Decimal
    passed: bool
    delivery_type: DeliveryType
    layer_failed: Optional[str] = None
    rejection_reason: Optional[str] = None
    is_ambiguous: bool = False
    is_price_anomaly: bool = False
    anomaly_reasons: list[str] = Field(default_factory=list)
    llm_invoked: bool = False
    llm_result: Optional[LLMClassificationResult] = None
    confidence: float = 1.0


class DemandMetrics(BaseModel):
    """Live recent-reviews + historical DB velocity & price-stability metrics."""

    recent_reviews_7d: int = 0
    latest_review_at: Optional[datetime] = None
    sales_delta_24h: Optional[int] = None
    price_7d_min: Optional[Decimal] = None
    price_7d_max: Optional[Decimal] = None
    price_stability_score: float = 0.75
    cumulative_top3_sales: int = 0
    max_competitor_sales: int = 0
    demand_proof_passed: bool = False
    is_high_velocity: bool = False
    per_product_reviews_7d: dict[int, int] = Field(default_factory=dict)
    per_product_latest_review_at: dict[int, datetime] = Field(default_factory=dict)


class WinnerCandidateEvaluation(BaseModel):
    """Complete evaluation record for a candidate game after Stage 1 gates & Stage 2 ranking."""

    xbox_game: XboxGameData
    xbox_cost_usd: Decimal
    effective_funding_rate: Decimal
    suggested_sell_price_usd: Decimal
    expected_net_profit_usd: Decimal
    roi_pct: Decimal
    profit_tier: ProfitTier
    required_profit_usd: Optional[Decimal] = None
    mode: WinnerMode = "balanced"
    is_eligible: bool
    gate_failure_reason: Optional[str] = None
    rank_score: float = 0.0
    score_breakdown: dict[str, float] = Field(default_factory=dict)
    verified_competitors: list[CompetitorListing] = Field(default_factory=list)
    excluded_competitor_pids: list[int] = Field(default_factory=list)
    rejected_verdicts: list[ClassificationVerdict] = Field(default_factory=list)
    all_verdicts: list[ClassificationVerdict] = Field(default_factory=list)
    demand: DemandMetrics = Field(default_factory=DemandMetrics)
    discovery_meta: dict[str, Any] = Field(default_factory=dict)
    opportunity_id: Optional[int] = None
    llm_calls_made: int = 0


class NearMissCandidate(BaseModel):
    """Diagnostic record for a top rejected candidate surfaced in the Near-Miss report."""

    xbox_product_id: str
    title: str
    edition: str = "Standard"
    xbox_cost_usd: Decimal
    suggested_sell_price_usd: Optional[Decimal] = None
    expected_net_profit_usd: Optional[Decimal] = None
    required_profit_usd: Optional[Decimal] = None
    profit_gap_usd: Optional[Decimal] = None
    rejection_reason: str
    is_on_sale: bool = False
    verified_competitors_count: int = 0
    reviews_7d: int = 0
    top3_sales: int = 0


class DiscoveryStats(BaseModel):
    """Counts summarizing Plati-First discovery, seller spy, and Xbox matching."""

    source_a_popular_items: int = 0
    source_b_seed_sellers_queried: int = 0
    source_b_auto_sellers_discovered: int = 0
    source_b_seller_items: int = 0
    source_d_xbox_deals: int = 0
    source_d_xbox_expanded: int = 0
    edition_expansions: int = 0
    store_owned_excluded_count: int = 0
    noise_filtered_pre_cluster: int = 0
    clusters_formed: int = 0
    clusters_evaluated: int = 0
    xbox_matched_giftable: int = 0
    xbox_unmatched_or_nongiftable: int = 0
    skipped_errors: int = 0
    seed_sellers_resolved: dict[str, int] = Field(default_factory=dict)
    auto_discovered_sellers: dict[str, int] = Field(default_factory=dict)


class WinnerFinderReport(BaseModel):
    """Top-level run summary persisted to JSON and printed by CLI."""

    started_at: datetime
    finished_at: datetime
    elapsed_seconds: float
    dry_run: bool
    mode: WinnerMode = "balanced"
    panic_stopped: bool = False
    database_dialect: str
    discovery_stats: DiscoveryStats = Field(default_factory=DiscoveryStats)
    evaluations_total: int = 0
    winners: list[WinnerCandidateEvaluation] = Field(default_factory=list)
    rejected_candidates: list[WinnerCandidateEvaluation] = Field(default_factory=list)
    near_misses: list[NearMissCandidate] = Field(default_factory=list)
    total_competitors_classified: int = 0
    total_competitors_rejected: int = 0
    rejection_counts_by_type: dict[str, int] = Field(default_factory=dict)
    llm_calls_total: int = 0
    skipped_errors: int = 0
    errors: list[str] = Field(default_factory=list)
