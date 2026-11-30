"""
src/core/pricing.py
===================
Pure financial calculation functions for the arbitrage engine.

RULES (read before modifying):
  1. ALL money inputs/outputs are Python `Decimal`, rounded to 2dp ROUND_HALF_UP.
  2. Never use float for financial totals — convert at the boundary only.
  3. These functions are PURE (no I/O, no DB calls, no settings side-effects).
     They receive their parameters explicitly so they are trivially testable.
  4. `select_best_ms_account` does touch live model objects but never the DB;
     it only reads attribute values from already-fetched ORM instances.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal
from typing import Optional, Sequence

from src.db.models import MSAccount

# ------------------------------------------------------------------ #
#  Constants & helpers                                                 #
# ------------------------------------------------------------------ #

TWO_PLACES = Decimal("0.01")


def _d(value: int | float | str | Decimal) -> Decimal:
    """Convert any numeric input to Decimal safely (via str to avoid float repr)."""
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _round2(value: Decimal) -> Decimal:
    """Round a Decimal to 2 decimal places using ROUND_HALF_UP (financial standard)."""
    return value.quantize(TWO_PLACES, rounding=ROUND_HALF_UP)


# ------------------------------------------------------------------ #
#  Core pricing functions                                              #
# ------------------------------------------------------------------ #


def calculate_net_profit(
    sell_price_usd: int | float | str | Decimal,
    xbox_us_price_usd: int | float | str | Decimal,
    funding_rate: int | float | str | Decimal,
    total_fee_pct: int | float | str | Decimal = Decimal("0.05"),
) -> Decimal:
    """
    Calculate the net profit (USD) of a single sale.

    Formula:
        cost_to_us       = xbox_us_price_usd × funding_rate
        platform_fees    = sell_price_usd × total_fee_pct
        net_profit       = sell_price_usd - cost_to_us - platform_fees

    Args:
        sell_price_usd:   The price we list and sell at on Digiseller/Plati.
        xbox_us_price_usd: The current US sale price on the Microsoft Store.
        funding_rate:      Fraction of USD list price that balance "costs" us
                           (e.g. 0.85 means $1 of balance costs us $0.85 real).
        total_fee_pct:     Combined platform/payout fee as a decimal fraction
                           (default 0.05 = 5%).

    Returns:
        Net profit in USD, rounded to 2dp (may be negative — signals bad deal).

    Raises:
        ValueError: If sell_price_usd or xbox_us_price_usd is negative.
    """
    sell = _d(sell_price_usd)
    cost_base = _d(xbox_us_price_usd)
    rate = _d(funding_rate)
    fee_pct = _d(total_fee_pct)

    if sell < Decimal("0"):
        raise ValueError(f"sell_price_usd must be >= 0, got {sell}")
    if cost_base < Decimal("0"):
        raise ValueError(f"xbox_us_price_usd must be >= 0, got {cost_base}")
    if not (Decimal("0") < rate <= Decimal("1")):
        raise ValueError(f"funding_rate must be in (0, 1], got {rate}")
    if not (Decimal("0") <= fee_pct < Decimal("1")):
        raise ValueError(f"total_fee_pct must be in [0, 1), got {fee_pct}")

    cost_to_us = cost_base * rate
    platform_fees = sell * fee_pct
    net_profit = sell - cost_to_us - platform_fees

    return _round2(net_profit)


def calculate_min_sell_price(
    xbox_us_price_usd: int | float | str | Decimal,
    funding_rate: int | float | str | Decimal,
    min_profit_usd: int | float | str | Decimal = Decimal("3.50"),
    total_fee_pct: int | float | str | Decimal = Decimal("0.05"),
) -> Decimal:
    """
    Calculate the minimum Digiseller listing price that guarantees at least
    `min_profit_usd` net profit after all fees.

    Derivation from the net_profit formula:
        net_profit = sell - (cost_base × rate) - (sell × fee_pct)
        net_profit = sell × (1 - fee_pct) - cost_base × rate
        sell × (1 - fee_pct) = net_profit + cost_base × rate
        sell = (net_profit + cost_base × rate) / (1 - fee_pct)

    Args:
        xbox_us_price_usd: Current US sale price on the Microsoft Store.
        funding_rate:       Fraction of USD list price that balance costs us.
        min_profit_usd:     Minimum acceptable net profit (default $3.50).
        total_fee_pct:      Combined platform/payout fee (default 5%).

    Returns:
        Minimum sell price in USD, rounded UP to 2dp (never under-price).

    Raises:
        ValueError: If inputs are out of range.
    """
    cost_base = _d(xbox_us_price_usd)
    rate = _d(funding_rate)
    min_profit = _d(min_profit_usd)
    fee_pct = _d(total_fee_pct)

    if cost_base < Decimal("0"):
        raise ValueError(f"xbox_us_price_usd must be >= 0, got {cost_base}")
    if not (Decimal("0") < rate <= Decimal("1")):
        raise ValueError(f"funding_rate must be in (0, 1], got {rate}")
    if min_profit < Decimal("0"):
        raise ValueError(f"min_profit_usd must be >= 0, got {min_profit}")
    if not (Decimal("0") <= fee_pct < Decimal("1")):
        raise ValueError(f"total_fee_pct must be in [0, 1), got {fee_pct}")

    cost_to_us = cost_base * rate
    numerator = min_profit + cost_to_us
    denominator = Decimal("1") - fee_pct

    min_sell = numerator / denominator
    # Always round CEILING so we never fall below the profit floor.
    # ROUND_HALF_UP could round DOWN (e.g. 12.631... → 12.63 is too low).
    return min_sell.quantize(TWO_PLACES, rounding=ROUND_CEILING)


def select_best_ms_account(
    accounts: Sequence[MSAccount],
    required_amount_usd: int | float | str | Decimal,
    max_gifts_24h: int = 3,
    max_gifts_14d: int = 8,
    max_balance_usd: float = 850.0,
) -> Optional[MSAccount]:
    """
    Select the optimal Microsoft account for fulfilling one order.

    Eligibility criteria (all must pass):
      1. status == 'active'
      2. cooldown_until is None OR cooldown_until <= now (UTC)
      3. balance_usd >= required_amount_usd
      4. balance_usd <= max_balance_usd  (anti-concentration safety)
      5. gifts_sent_24h < max_gifts_24h
      6. gifts_sent_14d < max_gifts_14d

    Selection priority (ascending tiebreak order):
      1st: Lowest gifts_sent_24h (preserve accounts with most daily quota)
      2nd: Lowest remaining balance that still covers the order
           (use accounts closer to empty first to avoid "dust" leftover,
            while still being able to cover the charge)
      3rd: Lowest funding_rate (cheapest cost of capital as last resort)

    Args:
        accounts:            Iterable of MSAccount ORM instances (already fetched).
        required_amount_usd: The Xbox US price we need to cover (Decimal/float).
        max_gifts_24h:       Per-account 24-hour gift cap (from settings).
        max_gifts_14d:       Per-account 14-day gift cap (from settings).
        max_balance_usd:     Maximum allowed balance per account (safety cap).

    Returns:
        The best eligible MSAccount, or None if no eligible account exists.
    """
    required = _d(required_amount_usd)
    now = datetime.now(tz=timezone.utc)

    eligible = []
    for acc in accounts:
        if acc.status != "active":
            continue
        if acc.cooldown_until is not None:
            # Ensure tz-aware comparison
            cd = acc.cooldown_until
            if cd.tzinfo is None:
                cd = cd.replace(tzinfo=timezone.utc)
            if cd > now:
                continue
        balance = _d(acc.balance_usd)
        if balance < required:
            continue
        if acc.balance_usd > max_balance_usd:
            continue
        if acc.gifts_sent_24h >= max_gifts_24h:
            continue
        if acc.gifts_sent_14d >= max_gifts_14d:
            continue
        eligible.append(acc)

    if not eligible:
        return None

    # Sort by (gifts_sent_24h ASC, remaining_balance ASC, funding_rate ASC)
    eligible.sort(
        key=lambda a: (
            a.gifts_sent_24h,
            float(_d(a.balance_usd) - required),  # smallest headroom first
            a.funding_rate,
        )
    )
    return eligible[0]
