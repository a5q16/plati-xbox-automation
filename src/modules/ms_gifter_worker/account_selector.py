"""
src/modules/ms_gifter_worker/account_selector.py
==============================================
Soft-quota-aware Microsoft account selection for assisted fulfillment and
listing coverage checks.

Rules:
  - Hard Eligibility Gate (Balance Only): an ``MSAccount`` is eligible whenever
    ``status == "active"`` AND ``balance_usd >= required_amount_usd``.
    ``gifts_sent_24h``, ``gifts_sent_14d``, and ``cooldown_until`` are NEVER
    hard blockers.
  - Soft Preference Ordering:
      1. Prefer active funded accounts below soft quota
         (rolled-over ``gifts_sent_24h < max_gifts_24h``,
         ``gifts_sent_14d < max_gifts_14d``, and not on active cooldown),
         ordered by ``(gifts_24h ASC, balance_usd - required ASC, funding_rate ASC)``.
      2. If all funded active accounts are at/above soft quota or on cooldown,
         FALL BACK to the highest-balance active account with
         ``balance_usd >= required_amount_usd`` (tie-broken by fewer 24h/14d
         gifts, lower funding rate, lower id) so normal Gift can be tried
         first with seamless fallback to Microsoft Family delivery.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional, Sequence

from src.core.config import settings
from src.db.models import MSAccountStatus


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _d(value: int | float | str | Decimal) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def effective_gifts_24h(
    account: Any,
    *,
    now: Optional[datetime] = None,
) -> int:
    """Return effective 24h gift count accounting for 24h window rollover."""
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cutoff_24h = now_utc - timedelta(hours=24)
    last_gift = _ensure_utc(getattr(account, "last_gift_at", None))
    raw_24h = int(getattr(account, "gifts_sent_24h", 0) or 0)
    if last_gift is not None and last_gift < cutoff_24h and raw_24h > 0:
        return 0
    return raw_24h


def is_account_over_soft_quota(
    account: Any,
    *,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
) -> bool:
    """Return True if ``account`` has reached/exceeded soft 24h or 14d gift limits."""
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D
    gifts_24h = int(getattr(account, "gifts_sent_24h", 0) or 0)
    gifts_14d = int(getattr(account, "gifts_sent_14d", 0) or 0)
    return gifts_24h >= cap_24h or gifts_14d >= cap_14d


def partition_funded_accounts(
    accounts: Sequence[Any],
    required_amount_usd: int | float | str | Decimal,
    *,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    max_balance_usd: Optional[float] = None,
    now: Optional[datetime] = None,
) -> tuple[list[Any], list[Any]]:
    """
    Filter ``accounts`` by the balance-only hard gate (``status == 'active'``
    and ``balance_usd >= required_amount_usd``) and identify the subset
    currently below soft gift/cooldown/balance-concentration preferences.

    Returns:
        ``(under_soft_quota_accounts, all_funded_active_accounts)``
    """
    required = _d(required_amount_usd)
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D
    cap_balance = (
        max_balance_usd if max_balance_usd is not None else settings.MAX_ACCOUNT_BALANCE_USD
    )

    funded: list[Any] = []
    under_soft_quota: list[Any] = []

    for acc in accounts:
        if getattr(acc, "status", None) != MSAccountStatus.active.value:
            continue
        bal = _d(getattr(acc, "balance_usd", 0.0))
        if bal < required:
            continue
        funded.append(acc)

        cd = _ensure_utc(getattr(acc, "cooldown_until", None))
        on_cooldown = cd is not None and cd > now_utc
        eff_24h = effective_gifts_24h(acc, now=now_utc)
        gifts_14d = int(getattr(acc, "gifts_sent_14d", 0) or 0)
        if (
            not on_cooldown
            and eff_24h < cap_24h
            and gifts_14d < cap_14d
            and float(bal) <= cap_balance
        ):
            under_soft_quota.append(acc)

    return under_soft_quota, funded


def select_eligible_ms_account(
    accounts: Sequence[Any],
    required_amount_usd: int | float | str | Decimal,
    *,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    max_balance_usd: Optional[float] = None,
    now: Optional[datetime] = None,
) -> Optional[Any]:
    """
    Select the best active ``MSAccount`` covering ``required_amount_usd``.

    - Tier 1 (preferred): under soft 24h/14d quota, not on cooldown, and within
      ``max_balance_usd``, ordered by ``(eff_24h ASC, headroom ASC, funding_rate ASC)``.
    - Tier 2 (soft-quota fallback): if no funded account satisfies soft limits,
      fall back to the highest-balance active account with
      ``balance_usd >= required_amount_usd``.
    - Returns ``None`` ONLY when no active account covers ``required_amount_usd``.
    """
    required = _d(required_amount_usd)
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    under_soft_quota, funded = partition_funded_accounts(
        accounts,
        required,
        max_gifts_24h=max_gifts_24h,
        max_gifts_14d=max_gifts_14d,
        max_balance_usd=max_balance_usd,
        now=now_utc,
    )

    if under_soft_quota:
        under_soft_quota.sort(
            key=lambda a: (
                effective_gifts_24h(a, now=now_utc),
                float(_d(getattr(a, "balance_usd", 0.0)) - required),
                float(getattr(a, "funding_rate", 1.0)),
                int(getattr(a, "id", 0) or 0),
            )
        )
        return under_soft_quota[0]

    if not funded:
        return None

    funded.sort(
        key=lambda a: (
            -_d(getattr(a, "balance_usd", 0.0)),
            effective_gifts_24h(a, now=now_utc),
            int(getattr(a, "gifts_sent_14d", 0) or 0),
            float(getattr(a, "funding_rate", 1.0)),
            int(getattr(a, "id", 0) or 0),
        )
    )
    return funded[0]
