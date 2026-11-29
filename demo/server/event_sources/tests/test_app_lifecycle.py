import asyncio
import os

import pytest
from fastapi.testclient import TestClient

import app as app_module


@pytest.mark.skipif(
    not os.getenv("I3X_EVENTS_TEST_DATABASE_URL"),
    reason="set I3X_EVENTS_TEST_DATABASE_URL for the disposable PostgreSQL integration test",
)
def test_application_starts_and_stops_enabled_event_provider():
    missing = object()
    original = app_module.config.get("events", missing)
    app_module.config["events"] = {
        "enabled": True,
        "provider": {
            "type": "postgres",
            "config": {"dsn_env": "I3X_EVENTS_TEST_DATABASE_URL"},
        },
    }
    try:
        with TestClient(app_module.app) as client:
            provider = client.app.state.event_provider
            assert asyncio.run(provider.health())["ready"] is True
            capabilities = client.get("/info").json()["result"]["capabilities"]
            assert capabilities["events"]["version"] == "0.4.0"
            assert capabilities["events"]["stream"] is True
        assert asyncio.run(provider.health())["ready"] is False
    finally:
        if original is missing:
            app_module.config.pop("events", None)
        else:
            app_module.config["events"] = original
