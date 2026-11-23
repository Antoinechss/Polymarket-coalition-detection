"""Shared test setup: tests must never use real keys or the network.

WHY set these before any import: common.params reads the environment when it
is imported, and load_dotenv doesn't override values that are already set.
"""

import os

os.environ["ENDPOINT_URL"] = "https://polygon-mainnet.invalid/v2/test"
os.environ["RELAY_API_KEY"] = "test"

import pytest
import requests


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Makes any accidental API call fail loudly instead of silently using quota."""
    def blocked(*args, **kwargs):
        raise AssertionError("A test tried to use the network")
    monkeypatch.setattr(requests.sessions.Session, "request", blocked)
