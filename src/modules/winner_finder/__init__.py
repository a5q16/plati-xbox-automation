"""
src/modules/winner_finder/
==========================
Phase 3 — Independent Plati-First Winner Finder Engine:
  - Plati-First Popularity + Seed & Auto-Discover Seller Spy (discovery.py)
  - Live Recent Reviews + CompetitorPriceHistory Velocity Tracking (demand.py)
  - 4-Layer Identity & Anomaly Classifier with Groq Fallback (classifier.py)
  - Hard-Gate + Tiered Profit Rule + Composite Ranking Engine (engine.py)
  - Bilingual Evidence Cards reusing deal_cards.py inline controls (evidence_card.py)
"""

from src.modules.winner_finder.classifier import (
    FourLayerClassifier,
    GroqClassifierClient,
)
from src.modules.winner_finder.demand import (
    CompetitorSnapshotInput,
    compute_historical_demand_metrics,
    fetch_product_reviews_7d,
    parse_digiseller_review_dt,
    record_competitor_snapshots,
)
from src.modules.winner_finder.discovery import (
    KNOWN_SEED_SELLER_IDS,
    PlatiFirstDiscovery,
    normalize_canonical_cluster_key,
)
from src.modules.winner_finder.engine import (
    WinnerFinderEngine,
    evaluate_profit_tier,
    rank_winners,
    run_winner_finder,
)
from src.modules.winner_finder.evidence_card import (
    format_evidence_card,
    send_evidence_card,
)
from src.modules.winner_finder.schemas import (
    ClassificationVerdict,
    DeliveryType,
    DemandMetrics,
    DiscoveredCandidateCluster,
    DiscoveryStats,
    LLMClassificationResult,
    PlatiRawListing,
    ProfitTier,
    WinnerCandidateEvaluation,
    WinnerFinderReport,
)

__all__ = [
    "ClassificationVerdict",
    "CompetitorSnapshotInput",
    "DeliveryType",
    "DemandMetrics",
    "DiscoveredCandidateCluster",
    "DiscoveryStats",
    "FourLayerClassifier",
    "GroqClassifierClient",
    "KNOWN_SEED_SELLER_IDS",
    "LLMClassificationResult",
    "PlatiFirstDiscovery",
    "PlatiRawListing",
    "ProfitTier",
    "WinnerCandidateEvaluation",
    "WinnerFinderEngine",
    "WinnerFinderReport",
    "compute_historical_demand_metrics",
    "evaluate_profit_tier",
    "fetch_product_reviews_7d",
    "format_evidence_card",
    "normalize_canonical_cluster_key",
    "parse_digiseller_review_dt",
    "rank_winners",
    "record_competitor_snapshots",
    "run_winner_finder",
    "send_evidence_card",
]
