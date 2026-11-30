"""
src/core/crypto.py
==================
Fernet symmetric encryption helpers for MS account credentials (CONTRACTS.md §8.4).
"""

from __future__ import annotations

from cryptography.fernet import Fernet

from src.core.config import settings


def get_encryption_key() -> bytes:
    """
    Load and validate the 32-byte url-safe base64 Fernet key from settings.ENCRYPTION_KEY.
    """
    raw_key = settings.ENCRYPTION_KEY.strip()
    if not raw_key:
        raise ValueError("ENCRYPTION_KEY is not configured in settings.")

    key_bytes = raw_key.encode("ascii")
    # Validate key format immediately so misconfigured keys fail fast.
    Fernet(key_bytes)
    return key_bytes


def encrypt(plaintext: str, key: bytes) -> str:
    """Encrypt a UTF-8 plaintext string using Fernet and return a base64 token string."""
    token = Fernet(key).encrypt(plaintext.encode("utf-8"))
    return token.decode("ascii")


def decrypt(ciphertext: str, key: bytes) -> str:
    """Decrypt a Fernet base64 token string back into UTF-8 plaintext."""
    plaintext = Fernet(key).decrypt(ciphertext.encode("ascii"))
    return plaintext.decode("utf-8")
