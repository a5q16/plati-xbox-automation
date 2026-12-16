"""
src/core/config.py
==================
Centralised application settings using pydantic-settings.
All values are loaded from environment variables / .env file.

Usage:
    from src.core.config import settings

    if settings.DRY_RUN:
        log.warning("DRY_RUN is active — no real purchases will occur")
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Application-wide settings.

    All monetary values stored as Python Decimal where precision matters.
    Float is acceptable for config (rate limits, percentages read once at
    startup and immediately converted to Decimal inside the pricing engine).
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # ------------------------------------------------------------------ #
    #  Digiseller                                                          #
    # ------------------------------------------------------------------ #
    DIGISELLER_SELLER_ID: int = 0
    DIGISELLER_API_KEY: str = ""

    # ------------------------------------------------------------------ #
    #  Telegram                                                            #
    # ------------------------------------------------------------------ #
    TELEGRAM_BOT_TOKEN: str = ""
    TELEGRAM_ADMIN_ID: int = 0
    TELEGRAM_QUIET_MODE: bool = True

    # ------------------------------------------------------------------ #
    #  Sleeping / Dead Listing Auto-Cleanup                                #
    # ------------------------------------------------------------------ #
    DEAD_LISTING_MIN_AGE_DAYS: int = 7
    DEAD_LISTING_MAX_VIEWS: int = 10

    # ------------------------------------------------------------------ #
    #  Database                                                            #
    # ------------------------------------------------------------------ #
    DATABASE_URL: str = "sqlite+aiosqlite:///./plati_arbitrage.db"

    # ------------------------------------------------------------------ #
    #  Business defaults                                                   #
    # ------------------------------------------------------------------ #
    DEFAULT_FUNDING_RATE: float = 0.85
    MIN_NET_PROFIT_USD: float = 3.50

    # Individual fee components (kept separate for transparency)
    DIGISELLER_FEE_PCT: float = 0.03
    AFFILIATE_BUFFER_PCT: float = 0.01
    WMT_WITHDRAW_PCT: float = 0.008
    WMT_FIXED_AMORTIZED_PCT: float = 0.002

    # Derived / override — must equal the sum of the four above
    TOTAL_FEE_PCT: float = 0.05

    # Payout currency — MUST remain WMT; enforced by validator below
    PAYOUT_CURRENCY: Literal["WMT"] = "WMT"

    # ------------------------------------------------------------------ #
    #  MS Account safety limits                                            #
    # ------------------------------------------------------------------ #
    MAX_ACCOUNT_BALANCE_USD: float = 850.00
    MAX_GIFTS_PER_ACCOUNT_24H: int = 3
    MAX_GIFTS_PER_ACCOUNT_14D: int = 8

    # Minutes before sale_end_at at which listing is shut off automatically
    SALE_EXPIRY_SHUTOFF_MINUTES: int = 45
    # Legacy hours setting kept for Winner Finder runway & backwards compatibility
    SALE_EXPIRY_SHUTOFF_HOURS: int = 3

    # ------------------------------------------------------------------ #
    #  Auto-Repricer                                                       #
    # ------------------------------------------------------------------ #
    REPRICER_INTERVAL_MINUTES: int = 5
    REPRICER_UNDERCUT_USD: float = 0.02
    REPRICER_LAUNCH_UNDERCUT_MIN_USD: float = 0.15
    REPRICER_LAUNCH_UNDERCUT_MAX_USD: float = 0.40
    REPRICER_MIN_CHANGE_USD: float = 0.02
    REPRICER_MAX_CACHE_AGE_HOURS: int = 24
    REPRICER_ANOMALY_COST_RATIO: float = 0.45
    REPRICER_ANOMALY_PEER_RATIO: float = 0.60

    # ------------------------------------------------------------------ #
    #  Fulfillment Portal                                                  #
    # ------------------------------------------------------------------ #
    PORTAL_BASE_URL: str = "http://localhost:8000"
    PORTAL_HOST: str = "0.0.0.0"
    PORTAL_PORT: int = 8000

    # ------------------------------------------------------------------ #
    #  Serverless Webhook & External Cron Security                         #
    # ------------------------------------------------------------------ #
    CRON_SECRET: str = ""

    # ------------------------------------------------------------------ #
    #  Safety switch                                                       #
    # ------------------------------------------------------------------ #
    DRY_RUN: bool = True  # MUST default True

    # ------------------------------------------------------------------ #
    #  Encryption                                                          #
    # ------------------------------------------------------------------ #
    ENCRYPTION_KEY: str = ""  # 32-byte url-safe base64 Fernet key

    # ------------------------------------------------------------------ #
    #  LLM (OpenAI-compatible / Groq)                                      #
    # ------------------------------------------------------------------ #
    LLM_API_BASE_URL: str = "https://api.groq.com/openai/v1"
    LLM_API_KEY: str = ""
    LLM_MODEL: str = "openai/gpt-oss-120b"
    GROQ_CLASSIFIER_MODEL: str = "llama-3.1-8b-instant"
    GROQ_CLASSIFIER_FALLBACK_MODEL: str = "llama-3.3-70b-versatile"

    # ------------------------------------------------------------------ #
    #  Winner Finder (Phase 3)                                             #
    # ------------------------------------------------------------------ #
    WINNER_LOW_TICKET_MAX_PRICE_USD: Decimal = Decimal("50.00")
    WINNER_LOW_TICKET_MIN_PROFIT_USD: Decimal = Decimal("1.75")
    WINNER_LOW_TICKET_REVIEWS_7D: int = 1
    WINNER_LOW_TICKET_SALES_DELTA_24H: int = 1
    WINNER_LOW_TICKET_TOP3_SALES: int = 25
    WINNER_HIGH_VELOCITY_REVIEWS_7D: int = 1
    WINNER_HIGH_VELOCITY_SALES_DELTA_24H: int = 1
    WINNER_DEMAND_PROOF_TOP3_SALES: int = 15
    WINNER_DEMAND_PROOF_MAX_COMP_SALES: int = 20
    WINNER_IMPULSE_MAX_PRICE_USD: Decimal = Decimal("20.00")
    WINNER_IMPULSE_BALANCED_MIN_PROFIT_USD: Decimal = Decimal("1.25")
    WINNER_IMPULSE_ROTATION_MIN_PROFIT_USD: Decimal = Decimal("1.00")
    WINNER_TIER_A_MAX_PRICE_USD: Decimal = Decimal("30.00")
    WINNER_TIER_A_BALANCED_MIN_PROFIT_USD: Decimal = Decimal("1.50")
    WINNER_TIER_A_ROTATION_MIN_PROFIT_USD: Decimal = Decimal("1.25")
    WINNER_TIER_B_BALANCED_MIN_PROFIT_USD: Decimal = Decimal("1.75")
    WINNER_TIER_B_ROTATION_MIN_PROFIT_USD: Decimal = Decimal("1.50")
    WINNER_TIER_C_ROTATION_MIN_PROFIT_USD: Decimal = Decimal("3.00")
    WINNER_LLM_CONFIDENCE_THRESHOLD: float = 0.80
    WINNER_SEED_SELLERS: str = (
        "NeMeNi,LMAO_94,FreshKeys,Gamesfor_Xbox,ossis,xboxigri,GamesSales,GamingParadise"
    )
    WINNER_DEFAULT_MAX_CANDIDATES: int = 150
    WINNER_DEFAULT_MAX_ALERTS: int = 15
    WINNER_CATALOGUER_PAGES: int = 10
    WINNER_SELLER_SPY_LIMIT: int = 25
    WINNER_SELLER_ROWS_LIMIT: int = 250

    # ------------------------------------------------------------------ #
    #  Logging                                                             #
    # ------------------------------------------------------------------ #
    LOG_LEVEL: str = "DEBUG"
    LOG_FILE: str = "logs/plati_arbitrage.log"

    # ------------------------------------------------------------------ #
    #  Validators                                                          #
    # ------------------------------------------------------------------ #
    @field_validator("PAYOUT_CURRENCY")
    @classmethod
    def _enforce_wmt(cls, v: str) -> str:
        if v != "WMT":
            raise ValueError(
                f"PAYOUT_CURRENCY must be 'WMT'. Got '{v}'. "
                "WMZ and WML are strictly forbidden."
            )
        return v

    @model_validator(mode="after")
    def _validate_fee_consistency(self) -> "Settings":
        """
        Warn (not crash) if TOTAL_FEE_PCT drifts from the sum of components.
        Allows overriding the total without changing each component in .env.
        """
        component_sum = (
            self.DIGISELLER_FEE_PCT
            + self.AFFILIATE_BUFFER_PCT
            + self.WMT_WITHDRAW_PCT
            + self.WMT_FIXED_AMORTIZED_PCT
        )
        if abs(component_sum - self.TOTAL_FEE_PCT) > 1e-9:
            import warnings

            warnings.warn(
                f"TOTAL_FEE_PCT={self.TOTAL_FEE_PCT} does not match the sum of "
                f"fee components ({component_sum:.6f}). "
                "Pricing engine uses TOTAL_FEE_PCT as the authoritative value.",
                stacklevel=2,
            )
        return self

    # ------------------------------------------------------------------ #
    #  Convenience helpers                                                 #
    # ------------------------------------------------------------------ #
    @property
    def total_fee_decimal(self) -> Decimal:
        return Decimal(str(self.TOTAL_FEE_PCT))

    @property
    def default_funding_rate_decimal(self) -> Decimal:
        return Decimal(str(self.DEFAULT_FUNDING_RATE))

    @property
    def min_net_profit_decimal(self) -> Decimal:
        return Decimal(str(self.MIN_NET_PROFIT_USD))

    @property
    def repricer_undercut_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_UNDERCUT_USD))

    @property
    def repricer_launch_undercut_min_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_LAUNCH_UNDERCUT_MIN_USD))

    @property
    def repricer_launch_undercut_max_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_LAUNCH_UNDERCUT_MAX_USD))

    @property
    def repricer_min_change_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_MIN_CHANGE_USD))

    @property
    def repricer_anomaly_cost_ratio_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_ANOMALY_COST_RATIO))

    @property
    def repricer_anomaly_peer_ratio_decimal(self) -> Decimal:
        return Decimal(str(self.REPRICER_ANOMALY_PEER_RATIO))

    @property
    def winner_low_ticket_max_price_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_LOW_TICKET_MAX_PRICE_USD))

    @property
    def winner_low_ticket_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_LOW_TICKET_MIN_PROFIT_USD))

    @property
    def winner_impulse_max_price_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_IMPULSE_MAX_PRICE_USD))

    @property
    def winner_impulse_balanced_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_IMPULSE_BALANCED_MIN_PROFIT_USD))

    @property
    def winner_impulse_rotation_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_IMPULSE_ROTATION_MIN_PROFIT_USD))

    @property
    def winner_tier_a_max_price_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_A_MAX_PRICE_USD))

    @property
    def winner_tier_a_balanced_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_A_BALANCED_MIN_PROFIT_USD))

    @property
    def winner_tier_a_rotation_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_A_ROTATION_MIN_PROFIT_USD))

    @property
    def winner_tier_b_balanced_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_B_BALANCED_MIN_PROFIT_USD))

    @property
    def winner_tier_b_rotation_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_B_ROTATION_MIN_PROFIT_USD))

    @property
    def winner_tier_c_rotation_min_profit_decimal(self) -> Decimal:
        return Decimal(str(self.WINNER_TIER_C_ROTATION_MIN_PROFIT_USD))

    @property
    def winner_seed_sellers_list(self) -> list[str]:
        return [s.strip() for s in str(self.WINNER_SEED_SELLERS).split(",") if s.strip()]


# Singleton — import this everywhere
settings = Settings()
