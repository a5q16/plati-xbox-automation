"""
src/modules/ms_gifter_worker/__init__.py
========================================
Module E: Assisted Manual Fulfillment + Outlook OAuth2 Auto-Capture.
"""

from src.modules.ms_gifter_worker.account_parser import (
    BulkImportErrorItem,
    BulkImportResult,
    ParsedMSAccount,
    bulk_import_accounts,
    decode_secret_payload,
    decrypt_account_password,
    decrypt_account_secret,
    encode_outlook_oauth2_secret,
    encode_totp_secret,
    encrypt_account_credentials,
    parse_account_line,
    parse_bulk_accounts,
)
from src.modules.ms_gifter_worker.assisted_fulfillment import (
    FulfillmentStates,
    MANUAL_DELIVERED_IN_CHAT,
    build_fulfillment_keyboard,
    build_fulfillment_router,
    complete_manual_order_without_chat,
    complete_order_delivery,
    dispatch_assisted_order,
    format_digiseller_delivery_message,
    format_fulfillment_card,
    normalize_and_validate_xbox_key,
    poll_and_deliver_xbox_code,
    switch_order_account,
)
from src.modules.ms_gifter_worker.outlook_oauth import (
    DRY_RUN_SECURITY_OTP,
    DRY_RUN_XBOX_GIFT_CODE,
    EmailMessageRecord,
    OutlookOAuthReader,
    extract_security_otp_from_text,
    extract_xbox_gift_code_from_text,
)

__all__ = [
    "BulkImportErrorItem",
    "BulkImportResult",
    "DRY_RUN_SECURITY_OTP",
    "DRY_RUN_XBOX_GIFT_CODE",
    "EmailMessageRecord",
    "FulfillmentStates",
    "MANUAL_DELIVERED_IN_CHAT",
    "OutlookOAuthReader",
    "ParsedMSAccount",
    "build_fulfillment_keyboard",
    "build_fulfillment_router",
    "bulk_import_accounts",
    "complete_manual_order_without_chat",
    "complete_order_delivery",
    "decode_secret_payload",
    "decrypt_account_password",
    "decrypt_account_secret",
    "dispatch_assisted_order",
    "encode_outlook_oauth2_secret",
    "encode_totp_secret",
    "encrypt_account_credentials",
    "extract_security_otp_from_text",
    "extract_xbox_gift_code_from_text",
    "format_digiseller_delivery_message",
    "format_fulfillment_card",
    "normalize_and_validate_xbox_key",
    "parse_account_line",
    "parse_bulk_accounts",
    "poll_and_deliver_xbox_code",
    "switch_order_account",
]
