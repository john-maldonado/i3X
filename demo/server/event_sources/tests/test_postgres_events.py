import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import threading
import time
import uuid

import psycopg
from psycopg.types.json import Jsonb
import pytest

from event_sources.event_interface import (
    EventProviderConfigurationError,
    EventProviderError,
)
from event_sources.postgres.postgres_event_provider import PostgresEventProvider


DATABASE_URL = os.getenv("I3X_EVENTS_TEST_DATABASE_URL")
CATALOG = Path(__file__).resolve().parents[1] / "fixtures" / "manufacturing.json"

pytestmark = pytest.mark.skipif(
    not DATABASE_URL,
    reason="set I3X_EVENTS_TEST_DATABASE_URL for PostgreSQL event integration tests",
)


@pytest.fixture
def provider():
    value = PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(CATALOG),
            "min_pool_size": 1,
            "max_pool_size": 4,
        }
    )
    asyncio.run(value.start())
    yield value
    asyncio.run(value.stop())


def event(*, event_id=None, version=1, payload=None, declaration_id=None):
    value = {
        "eventId": event_id or f"urn:uuid:{uuid.uuid4()}",
        "eventType": {
            "elementId": "conformance.BatchCompleted",
            "version": version,
        },
        "source": "phase-2-integration",
        "occurredAt": "2026-11-29T20:00:00Z",
        "payload": payload or {"batchNumber": 9, "actualWeightLb": 2400},
    }
    if declaration_id is not None:
        value["declarationId"] = declaration_id
    return value


def call(awaitable):
    return asyncio.run(awaitable)


def test_catalog_discovery_and_inherited_declaration(provider):
    types = call(
        provider.list_event_types(
            element_id="demo.MachineAlarm",
            principal_id="integration",
            scope_id="all",
        )
    )
    assert len(types) == 1
    assert types[0]["baseType"] == {
        "elementId": "demo.EquipmentEvent",
        "version": 1,
    }
    assert len(types[0]["schema"]["allOf"]) == 3

    declarations = call(
        provider.list_event_declarations(
            filters={"relatedElementId": "pump-101"},
            principal_id="integration",
            scope_id="all",
        )
    )
    assert [item["elementId"] for item in declarations] == [
        "pump-101-machine-alarm"
    ]
    assert declarations[0]["inheritedFrom"] == "machine-alarm-template"


def test_object_discovery_ignores_non_mount_references(provider):
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE i3x_events.declaration SET references_json = %s "
                "WHERE element_id = 'demo-batch-completed'",
                (
                    Jsonb(
                        [
                            {
                                "relationshipTypeElementId": "CausedBy",
                                "targetElementId": "pump-101",
                            }
                        ]
                    ),
                ),
            )

    declarations = call(
        provider.list_event_declarations(
            filters={"relatedElementId": "pump-101"},
            principal_id="integration",
            scope_id="all",
        )
    )

    assert [item["elementId"] for item in declarations] == [
        "pump-101-machine-alarm"
    ]
    assert declarations[0]["references"] == [
        {
            "relationshipTypeElementId": "DeclaredAt",
            "targetElementId": "pump-101",
        }
    ]


def test_durable_idempotent_publication_and_retrieval(provider):
    request = event(declaration_id="demo-batch-completed")
    first = call(
        provider.publish_event(request, principal_id="integration", scope_id="all")
    )
    assert first["duplicate"] is False
    duplicate = call(
        provider.publish_event(request, principal_id="integration", scope_id="all")
    )
    assert duplicate == {**first, "duplicate": True}

    retrieved = call(
        provider.get_event(
            request["eventId"], principal_id="integration", scope_id="all"
        )
    )
    assert retrieved["payload"] == request["payload"]
    assert retrieved["eventType"] == request["eventType"]
    assert retrieved["declarationId"] == "demo-batch-completed"
    assert retrieved["recordedAt"] == first["recordedAt"]

    conflict = {**request, "payload": {**request["payload"], "actualWeightLb": 1}}
    with pytest.raises(EventProviderError) as error:
        call(
            provider.publish_event(
                conflict, principal_id="integration", scope_id="all"
            )
        )
    assert (error.value.status, error.value.code) == (409, "EVENT_ID_CONFLICT")


def test_retry_distinguishes_boolean_marker_from_numeric_marker(provider):
    request = event(payload={"equipmentId":"pump-101", "severity":2, "message":"Synthetic alarm", "marker":1})
    request["eventType"] = {"elementId":"demo.MachineAlarm", "version":1}
    actor = {"principal_id":"integration", "scope_id":"all"}
    first = call(provider.publish_event(request, **actor))
    assert first["duplicate"] is False
    request["payload"]["marker"] = True
    with pytest.raises(EventProviderError) as error:
        call(provider.publish_event(request, **actor))
    assert (error.value.status, error.value.code) == (409, "EVENT_ID_CONFLICT")


def test_publication_rejects_schema_abstract_and_declaration_mismatch(provider):
    invalid = event(payload={"batchNumber": 9})
    with pytest.raises(EventProviderError) as schema_error:
        call(
            provider.publish_event(
                invalid, principal_id="integration", scope_id="all"
            )
        )
    assert (schema_error.value.status, schema_error.value.code) == (
        422,
        "INVALID_SCHEMA",
    )

    abstract = {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {"elementId": "demo.EquipmentEvent", "version": 1},
        "source": "phase-2-integration",
        "occurredAt": "2026-11-29T20:00:00Z",
        "payload": {"equipmentId": "pump-101"},
    }
    with pytest.raises(EventProviderError) as abstract_error:
        call(
            provider.publish_event(
                abstract, principal_id="integration", scope_id="all"
            )
        )
    assert abstract_error.value.code == "INVALID_EVENT_TYPE"

    mismatch = event(declaration_id="pump-101-machine-alarm")
    with pytest.raises(EventProviderError) as declaration_error:
        call(
            provider.publish_event(
                mismatch, principal_id="integration", scope_id="all"
            )
        )
    assert declaration_error.value.code == "INVALID_DECLARATION"


def test_retired_declaration_preserves_retry_but_rejects_new_event(provider):
    accepted = event(declaration_id="demo-batch-completed")
    first = call(
        provider.publish_event(accepted, principal_id="integration", scope_id="all")
    )
    with psycopg.connect(DATABASE_URL, autocommit=False) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT last_position FROM i3x_events.stream_head "
                "WHERE singleton = true FOR UPDATE"
            )
            cursor.fetchone()
            cursor.execute(
                "UPDATE i3x_events.declaration SET status = 'retired' "
                "WHERE element_id = 'demo-batch-completed'"
            )
        connection.commit()
    try:
        duplicate = call(
            provider.publish_event(
                accepted, principal_id="integration", scope_id="all"
            )
        )
        assert duplicate == {**first, "duplicate": True}

        with pytest.raises(EventProviderError) as error:
            call(
                provider.publish_event(
                    event(declaration_id="demo-batch-completed"),
                    principal_id="integration",
                    scope_id="all",
                )
            )
        assert error.value.code == "INVALID_DECLARATION"
    finally:
        with psycopg.connect(DATABASE_URL, autocommit=False) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT last_position FROM i3x_events.stream_head "
                    "WHERE singleton = true FOR UPDATE"
                )
                cursor.fetchone()
                cursor.execute(
                    "UPDATE i3x_events.declaration SET status = 'active' "
                    "WHERE element_id = 'demo-batch-completed'"
                )
            connection.commit()


def test_catalog_versions_are_immutable(provider, tmp_path):
    document = json.loads(CATALOG.read_text(encoding="utf-8"))
    document["eventTypes"][0]["displayName"] = "Changed after acceptance"
    changed_catalog = tmp_path / "changed-catalog.json"
    changed_catalog.write_text(json.dumps(document), encoding="utf-8")
    conflicting = PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(changed_catalog),
        }
    )
    with pytest.raises(
        EventProviderConfigurationError, match="Immutable event type version"
    ):
        call(conflicting.start())
    call(conflicting.stop())


def test_occurrence_survives_provider_restart(provider):
    request = event()
    receipt = call(
        provider.publish_event(request, principal_id="integration", scope_id="all")
    )
    call(provider.stop())
    call(provider.start())
    retrieved = call(
        provider.get_event(
            request["eventId"], principal_id="integration", scope_id="all"
        )
    )
    assert retrieved["recordedAt"] == receipt["recordedAt"]


def test_declaration_version_roll_preserves_historical_occurrence(provider, tmp_path):
    historical = event(declaration_id="demo-batch-completed")
    call(
        provider.publish_event(
            historical, principal_id="integration", scope_id="all"
        )
    )
    document = json.loads(CATALOG.read_text(encoding="utf-8"))
    declaration = next(
        item
        for item in document["eventDeclarations"]
        if item["elementId"] == "demo-batch-completed"
    )
    declaration["supportedVersions"] = [2]
    rolled_catalog = tmp_path / "rolled-catalog.json"
    rolled_catalog.write_text(json.dumps(document), encoding="utf-8")
    reconciler = PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(rolled_catalog),
        }
    )
    call(reconciler.start())
    call(reconciler.stop())
    try:
        with pytest.raises(EventProviderError) as error:
            call(
                provider.publish_event(
                    event(declaration_id="demo-batch-completed"),
                    principal_id="integration",
                    scope_id="all",
                )
            )
        assert error.value.code == "INVALID_DECLARATION"

        current = event(
            version=2,
            payload={
                "batchNumber": 10,
                "actualWeightLb": 2401,
                "disposition": "Accepted",
            },
            declaration_id="demo-batch-completed",
        )
        assert call(
            provider.publish_event(
                current, principal_id="integration", scope_id="all"
            )
        )["duplicate"] is False
        assert call(
            provider.get_event(
                historical["eventId"], principal_id="integration", scope_id="all"
            )
        )["eventType"]["version"] == 1
    finally:
        restore = PostgresEventProvider(
            {
                "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
                "catalog_path": str(CATALOG),
            }
        )
        call(restore.start())
        call(restore.stop())


def test_stream_head_gate_prevents_later_commit_overtaking_lower_position(provider):
    first = event()
    second = event()
    connection = psycopg.connect(DATABASE_URL, autocommit=False)
    started = threading.Event()

    def publish_second():
        started.set()
        return call(
            provider.publish_event(
                second, principal_id="integration", scope_id="all"
            )
        )

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET LOCAL synchronous_commit = on")
            cursor.execute(
                "SELECT last_position, GREATEST(clock_timestamp(), last_recorded_at) "
                "FROM i3x_events.stream_head WHERE singleton = true FOR UPDATE"
            )
            initial_position, recorded_at = cursor.fetchone()
            position = initial_position + 1
            cursor.execute(
                "INSERT INTO i3x_events.publication_receipt "
                "(event_id, position, recorded_at, original_request) VALUES (%s, %s, %s, %s)",
                (first["eventId"], position, recorded_at, Jsonb(first)),
            )
            cursor.execute(
                "INSERT INTO i3x_events.event_log "
                "(position, event_id, event_type_id, event_version, occurred_at, "
                "recorded_at, source, payload, references_json) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    position,
                    first["eventId"],
                    first["eventType"]["elementId"],
                    first["eventType"]["version"],
                    first["occurredAt"],
                    recorded_at,
                    first["source"],
                    Jsonb(first["payload"]),
                    Jsonb([]),
                ),
            )
            cursor.execute(
                "UPDATE i3x_events.stream_head SET last_position = %s, "
                "last_recorded_at = %s WHERE singleton = true",
                (position, recorded_at),
            )

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(publish_second)
            assert started.wait(timeout=2)
            time.sleep(0.25)
            assert not future.done(), "later publisher bypassed the stream-head lock"

            with psycopg.connect(DATABASE_URL, autocommit=True) as reader:
                with reader.cursor() as cursor:
                    cursor.execute(
                        "SELECT last_position FROM i3x_events.stream_head WHERE singleton = true"
                    )
                    assert cursor.fetchone()[0] == initial_position
                    cursor.execute(
                        "SELECT count(*) FROM i3x_events.event_log "
                        "WHERE event_id IN (%s, %s)",
                        (first["eventId"], second["eventId"]),
                    )
                    assert cursor.fetchone()[0] == 0

            connection.commit()
            receipt = future.result(timeout=5)
            assert receipt["duplicate"] is False

        with psycopg.connect(DATABASE_URL, autocommit=True) as reader:
            with reader.cursor() as cursor:
                cursor.execute(
                    "SELECT event_id, position FROM i3x_events.event_log "
                    "WHERE event_id IN (%s, %s) ORDER BY position",
                    (first["eventId"], second["eventId"]),
                )
                assert cursor.fetchall() == [
                    (first["eventId"], position),
                    (second["eventId"], position + 1),
                ]
    finally:
        if not connection.closed:
            connection.rollback()
            connection.close()


def test_rolled_back_publication_does_not_advance_stream_head(provider):
    request = event()
    with psycopg.connect(DATABASE_URL, autocommit=False) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT last_position FROM i3x_events.stream_head "
                "WHERE singleton = true FOR UPDATE"
            )
            initial_position = cursor.fetchone()[0]
            cursor.execute(
                "UPDATE i3x_events.stream_head SET last_position = %s "
                "WHERE singleton = true",
                (initial_position + 1,),
            )
        connection.rollback()

    call(
        provider.publish_event(request, principal_id="integration", scope_id="all")
    )
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT position FROM i3x_events.event_log WHERE event_id = %s",
                (request["eventId"],),
            )
            assert cursor.fetchone()[0] == initial_position + 1
