"""
Test configuration file for pytest.
"""

from importlib.metadata import version

import httpx
import httpx2
import pytest


@pytest.fixture
def broker_http():
    """Intercept the HTTP client used by the installed pinotdb SDK."""
    return httpx if version("pinotdb").startswith("9.") else httpx2
