"""
tests/conftest.py
=================
Shared pytest fixtures and async configuration.
"""

import pytest


# asyncio_mode = "auto" in pyproject.toml handles async test discovery.
# This file exists to allow future shared fixtures (e.g. http client mocks).
