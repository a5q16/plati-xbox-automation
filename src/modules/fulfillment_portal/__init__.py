"""
src/modules/fulfillment_portal/__init__.py
==========================================
Module D: FastAPI + Jinja2 Buyer Fulfillment & Review-Bonus Portal.
"""

from src.modules.fulfillment_portal.main import app, create_app
from src.modules.fulfillment_portal.routes import ClaimBonusRequest, router

__all__ = [
    "ClaimBonusRequest",
    "app",
    "create_app",
    "router",
]
