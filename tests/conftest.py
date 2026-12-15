import pytest

from app import connections


@pytest.fixture(autouse=True)
def _no_random_schema_breakers(monkeypatch):
    """The share of planted text incomes is random: tests that count sent rows must not see it unless they ask for it."""
    from app.config import settings
    monkeypatch.setattr(settings, "STREAM_SCHEMA_BREAKERS", 0.0)


@pytest.fixture(autouse=True)
def _test_client_host(monkeypatch):
    """The TestClient calls the app as Host 'testserver': that is a known name in tests (see app/hosts.py)."""
    from app.config import settings
    monkeypatch.setattr(settings, "ALLOWED_HOSTS", "testserver")


@pytest.fixture(autouse=True)
def _environment_settings():
    """Connection overrides are copied onto the global settings object. Put the environment values back after every test,
    so a test that saved an override cannot leak into the next one."""
    yield
    connections.restore_environment()
