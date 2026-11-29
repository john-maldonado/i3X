"""Opt-in Docker restart fault injection for the disposable PostgreSQL provider."""

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import uuid

import pytest

from event_sources.postgres.postgres_event_provider import PostgresEventProvider


DATABASE_URL = os.getenv("I3X_EVENTS_TEST_DATABASE_URL")
RUN_RESTART = os.getenv("I3X_EVENTS_RUN_DOCKER_RESTART_TEST") == "1"
EVENT_SOURCES = Path(__file__).resolve().parents[1]
CATALOG = EVENT_SOURCES / "fixtures" / "manufacturing.json"
COMPOSE = EVENT_SOURCES / "postgres" / "compose.yaml"

pytestmark = pytest.mark.skipif(
    not DATABASE_URL or not RUN_RESTART,
    reason=(
        "set I3X_EVENTS_TEST_DATABASE_URL and explicitly opt in with "
        "I3X_EVENTS_RUN_DOCKER_RESTART_TEST=1"
    ),
)


def call(awaitable):
    return asyncio.run(awaitable)


def provider():
    return PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(CATALOG),
            "open_timeout_seconds": 30,
        }
    )


def test_durable_occurrence_and_unacknowledged_delivery_survive_database_restart():
    before = provider()
    call(before.start())
    source = f"database-restart-{uuid.uuid4()}"
    client_id = f"database-restart-client-{uuid.uuid4()}"
    subscription = call(
        before.create_subscription(
            {
                "clientId": client_id,
                "registrations": [
                    {
                        "registrationId": "durability",
                        "filter": {"sources": [source]},
                    }
                ],
            },
            principal_id="restart-test",
            scope_id="all",
        )
    )
    occurrence = {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {
            "elementId": "conformance.BatchCompleted",
            "version": "1.0.0",
        },
        "source": source,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": {"batchNumber": 9001, "actualWeightLb": 2400},
    }
    call(
        before.publish_event(
            occurrence, principal_id="restart-test", scope_id="all"
        )
    )
    key = {
        "clientId": client_id,
        "subscriptionId": subscription["subscriptionId"],
    }
    first = call(
        before.sync(key, principal_id="restart-test", scope_id="all")
    )["registrations"][0]
    assert first["deliveries"][0]["event"]["eventId"] == occurrence["eventId"]
    call(before.stop())

    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "restart", "postgres"],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "up", "-d", "--wait"],
        check=True,
        capture_output=True,
        text=True,
    )

    after = provider()
    call(after.start())
    try:
        retained = call(
            after.get_event(
                occurrence["eventId"], principal_id="restart-test", scope_id="all"
            )
        )
        assert retained["payload"] == occurrence["payload"]
        repeated = call(
            after.sync(key, principal_id="restart-test", scope_id="all")
        )["registrations"][0]
        assert repeated["deliveries"][0]["event"]["eventId"] == occurrence["eventId"]
        call(
            after.acknowledge(
                {
                    **key,
                    "acknowledgments": [
                        {
                            "registrationId": "durability",
                            "cursor": repeated["checkpointCursor"],
                        }
                    ],
                },
                principal_id="restart-test",
                scope_id="all",
            )
        )
        call(
            after.delete_subscription(
                key, principal_id="restart-test", scope_id="all"
            )
        )
    finally:
        call(after.stop())
