import asyncio
import os

import pytest

from event_sources.event_interface import (
    EventProviderCapabilities,
    EventProviderConfigurationError,
    EventProviderError,
)
from event_sources.factory import EventProviderFactory
from event_sources.postgres.postgres_event_provider import PostgresEventProvider


def test_disabled_event_extension_has_no_provider():
    assert EventProviderFactory.create_event_provider(None) is None
    assert EventProviderFactory.create_event_provider({"enabled": False}) is None


def test_factory_keeps_event_provider_separate_from_object_sources():
    provider = EventProviderFactory.create_event_provider(
        {
            "enabled": True,
            "provider": {
                "type": "postgres",
                "config": {"dsn_env": "I3X_EVENTS_TEST_DATABASE_URL"},
            },
        }
    )
    assert isinstance(provider, PostgresEventProvider)


def test_capabilities_are_not_public_until_baseline_is_complete():
    assert EventProviderCapabilities(publish=True).as_public_dict() is None
    public = EventProviderCapabilities(baseline=True, publish=True).as_public_dict()
    assert public == {
        "version": "0.4.0",
        "declarations": False,
        "publish": True,
        "payloadFilter": False,
        "replay": False,
        "resume": False,
        "stream": False,
    }


def test_query_before_provider_start_has_stable_error():
    provider = PostgresEventProvider({"dsn_env": "I3X_EVENTS_TEST_DATABASE_URL"})
    with pytest.raises(EventProviderError) as error:
        asyncio.run(
            provider.query_events({}, principal_id="test", scope_id="test-scope")
        )
    assert (error.value.status, error.value.code) == (
        503,
        "TEMPORARILY_UNAVAILABLE",
    )


def test_postgres_provider_requires_indirect_database_configuration(monkeypatch):
    variable = "I3X_EVENTS_TEST_MISSING_DATABASE_URL"
    monkeypatch.delenv(variable, raising=False)
    provider = PostgresEventProvider({"dsn_env": variable})
    with pytest.raises(EventProviderConfigurationError):
        asyncio.run(provider.start())


@pytest.mark.skipif(
    not os.getenv("I3X_EVENTS_TEST_DATABASE_URL"),
    reason="set I3X_EVENTS_TEST_DATABASE_URL for the disposable PostgreSQL integration test",
)
def test_postgres_provider_lifecycle_against_migrated_database():
    async def exercise():
        provider = PostgresEventProvider(
            {"dsn_env": "I3X_EVENTS_TEST_DATABASE_URL", "min_pool_size": 1}
        )
        assert (await provider.health())["ready"] is False
        await provider.start()
        health = await provider.health()
        assert health["ready"] is True
        assert health["streamId"]
        await provider.stop()
        assert (await provider.health())["ready"] is False

    asyncio.run(exercise())
