"""
src/core/exceptions.py
======================
Platform-wide exception hierarchy adhering to CONTRACTS.md §9.
All custom exceptions inherit from PlatiBotError.
"""

from __future__ import annotations


class PlatiBotError(Exception):
    """Base class for all platform errors."""


class DigisellerAPIError(PlatiBotError):
    """Digiseller API returned an error code."""

    def __init__(self, code: int, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"Digiseller API error {code}: {message}")


class DigisellerPaymentUnverifiedError(PlatiBotError):
    """unique_code payment not confirmed."""


class OrderNotFoundError(PlatiBotError):
    """unique_code not found in DB."""


class OrderAlreadyProcessedError(PlatiBotError):
    """Order is already in a terminal state (delivered/refunded)."""


class MSLoginError(PlatiBotError):
    """Failed to log in to Microsoft account."""


class MSPriceChangedError(PlatiBotError):
    """MS Store price changed between scan and purchase."""


class MSKeyExtractionError(PlatiBotError):
    """Could not extract gift key from confirmation page."""


class MSDryRunGuard(PlatiBotError):
    """Raised to prevent actual purchase when DRY_RUN=True."""


class NoEligibleAccountError(PlatiBotError):
    """No MSAccount passes eligibility criteria for this order."""


class PanicStopError(PlatiBotError):
    """PANIC_STOP system setting is active."""


class XboxCatalogError(PlatiBotError):
    """Microsoft Store DisplayCatalog or Reco API error."""
