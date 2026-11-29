import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import time
import uuid

import pytest

from event_sources.event_interface import EventProviderError
from event_sources.postgres.postgres_event_provider import PostgresEventProvider


DATABASE_URL = os.getenv("I3X_EVENTS_TEST_DATABASE_URL")
CATALOG = Path(__file__).resolve().parents[1] / "fixtures" / "manufacturing.json"
pytestmark = pytest.mark.skipif(
    not DATABASE_URL,
    reason="set I3X_EVENTS_TEST_DATABASE_URL for historical query integration tests",
)


def call(awaitable):
    return asyncio.run(awaitable)


@pytest.fixture
def provider():
    value = PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(CATALOG),
        }
    )
    call(value.start())
    yield value
    call(value.stop())


def batch_event(source, occurred_at, weight=2400, **extra):
    return {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {
            "elementId": "conformance.BatchCompleted",
            "version": "1.0.0",
        },
        "source": source,
        "occurredAt": occurred_at,
        "payload": {"batchNumber": 9, "actualWeightLb": weight},
        **extra,
    }


def publish(provider, event):
    return call(
        provider.publish_event(event, principal_id="query-test", scope_id="all")
    )


def query(provider, request, scope="all"):
    return call(
        provider.query_events(
            request,
            principal_id="query-test",
            scope_id=scope,
        )
    )


def test_snapshot_pagination_excludes_late_arrival_after_high_water(provider):
    source = f"snapshot-{uuid.uuid4()}"
    base = datetime(2026, 11, 29, 18, 0, tzinfo=timezone.utc)
    events = [
        batch_event(source, (base + timedelta(seconds=index)).isoformat())
        for index in range(3)
    ]
    for item in events:
        publish(provider, item)

    first = query(
        provider,
        {"filter": {"sources": [source]}, "limit": 1},
    )
    assert first["historyCoverage"] == "availableOnly"
    assert first["nextPageCursor"]
    snapshot = first["snapshotCursor"]

    late = batch_event(source, (base - timedelta(seconds=1)).isoformat())
    publish(provider, late)

    seen = [item["eventId"] for item in first["events"]]
    page = first
    while page.get("nextPageCursor"):
        page = query(
            provider,
            {
                "filter": {
                    "sources": [source, source],
                    "includeDerivedTypes": False,
                    "predicates": [],
                },
                "limit": 2,
                "pageCursor": page["nextPageCursor"],
            },
        )
        assert page["snapshotCursor"] == snapshot
        seen.extend(item["eventId"] for item in page["events"])
    assert seen == [item["eventId"] for item in events]
    assert late["eventId"] not in seen


def test_query_filters_predicates_context_versions_and_derived_types(provider):
    source = f"filters-{uuid.uuid4()}"
    occurred_at = "2026-11-29T19:00:00Z"
    low = batch_event(source, occurred_at, weight=1000, correlationId="work-1")
    high = batch_event(source, occurred_at, weight=3000, correlationId="work-1")
    publish(provider, low)
    publish(provider, high)

    page = query(
        provider,
        {
            "filter": {
                "namespaceUris": ["urn:i3x:conformance"],
                "eventTypeIds": ["conformance.BatchCompleted"],
                "typeVersions": [
                    {
                        "elementId": "conformance.BatchCompleted",
                        "version": "1.0.0",
                    }
                ],
                "sources": [source],
                "correlationIds": ["work-1"],
                "predicates": [
                    {
                        "path": "/payload/actualWeightLb",
                        "operator": "gt",
                        "value": 2000,
                    }
                ],
            }
        },
    )
    assert [item["eventId"] for item in page["events"]] == [high["eventId"]]

    alarm = {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {"elementId": "demo.MachineAlarm", "version": "1.0.0"},
        "source": source,
        "occurredAt": occurred_at,
        "declarationId": "pump-101-machine-alarm",
        "payload": {
            "equipmentId": "pump-101",
            "severity": 4,
            "message": "High vibration",
        },
    }
    publish(provider, alarm)
    page = query(
        provider,
        {
            "filter": {
                "eventTypeIds": ["demo.EquipmentEvent"],
                "includeDerivedTypes": True,
                "relatedElementIds": ["pump-101"],
                "sources": [source],
            }
        },
    )
    assert [item["eventId"] for item in page["events"]] == [alarm["eventId"]]


def test_bounded_query_coverage_and_recorded_time_basis(provider):
    source = f"bounded-{uuid.uuid4()}"
    event = batch_event(source, "2020-01-01T00:00:00Z")
    receipt = publish(provider, event)
    recorded = receipt["recordedAt"]
    page = query(
        provider,
        {
            "filter": {"sources": [source]},
            "timeBasis": "recordedAt",
            "startTime": (recorded - timedelta(seconds=1)).isoformat(),
            "endTime": (recorded + timedelta(seconds=1)).isoformat(),
        },
    )
    assert page["historyCoverage"] == "unknown"
    assert [item["eventId"] for item in page["events"]] == [event["eventId"]]


def test_occurred_bounds_and_event_id_tiebreak_are_exact(provider):
    source = f"bounds-{uuid.uuid4()}"
    prefix = f"event-{uuid.uuid4()}"
    start = "2026-11-29T19:30:00Z"
    end = "2026-11-29T19:30:01Z"
    at_start_b = {**batch_event(source, start), "eventId": f"{prefix}-b"}
    at_start_a = {**batch_event(source, start), "eventId": f"{prefix}-a"}
    at_end = {**batch_event(source, end), "eventId": f"{prefix}-end"}
    for event in (at_start_b, at_end, at_start_a):
        publish(provider, event)

    page = query(
        provider,
        {
            "filter": {"sources": [source]},
            "startTime": start,
            "endTime": end,
        },
    )
    assert [item["eventId"] for item in page["events"]] == [
        at_start_a["eventId"],
        at_start_b["eventId"],
    ]


def test_page_cursor_rejects_query_scope_and_purpose_mismatch(provider):
    source = f"cursor-{uuid.uuid4()}"
    for second in range(2):
        publish(provider, batch_event(source, f"2026-11-29T20:00:0{second}Z"))
    first = query(provider, {"filter": {"sources": [source]}, "limit": 1})
    page_cursor = first["nextPageCursor"]

    with pytest.raises(EventProviderError) as mismatch:
        query(
            provider,
            {"filter": {"sources": [source, "broader"]}, "pageCursor": page_cursor},
        )
    assert (mismatch.value.status, mismatch.value.code) == (
        409,
        "QUERY_CURSOR_MISMATCH",
    )

    with pytest.raises(EventProviderError) as scope:
        query(
            provider,
            {"filter": {"sources": [source]}, "pageCursor": page_cursor},
            scope="different",
        )
    assert (scope.value.status, scope.value.code) == (409, "CURSOR_SCOPE_MISMATCH")

    with pytest.raises(EventProviderError) as purpose:
        query(
            provider,
            {
                "filter": {"sources": [source]},
                "pageCursor": first["snapshotCursor"],
            },
        )
    assert (purpose.value.status, purpose.value.code) == (422, "INVALID_CURSOR")

    with pytest.raises(EventProviderError) as invalid_filter:
        query(
            provider,
            {
                "filter": {
                    "predicates": [
                        {
                            "path": "/payload/actualWeightLb",
                            "operator": "matches",
                            "value": 1,
                        }
                    ]
                }
            },
        )
    assert (invalid_filter.value.status, invalid_filter.value.code) == (
        422,
        "INVALID_FILTER",
    )


def test_page_cursor_survives_provider_restart(provider):
    source = f"restart-{uuid.uuid4()}"
    for second in range(2):
        publish(provider, batch_event(source, f"2026-11-29T20:30:0{second}Z"))
    first = query(provider, {"filter": {"sources": [source]}, "limit": 1})

    call(provider.stop())
    call(provider.start())

    second = query(
        provider,
        {
            "filter": {"sources": [source]},
            "limit": 1,
            "pageCursor": first["nextPageCursor"],
        },
    )
    assert second["snapshotCursor"] == first["snapshotCursor"]
    assert len(second["events"]) == 1
    assert second.get("nextPageCursor") is None


def test_expired_page_cursor_fails_without_restart():
    provider = PostgresEventProvider(
        {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
            "catalog_path": str(CATALOG),
            "snapshot_ttl_seconds": 1,
        }
    )
    call(provider.start())
    try:
        source = f"expiry-{uuid.uuid4()}"
        for second in range(2):
            publish(provider, batch_event(source, f"2026-11-29T21:00:0{second}Z"))
        first = query(provider, {"filter": {"sources": [source]}, "limit": 1})
        time.sleep(1.1)
        with pytest.raises(EventProviderError) as expired:
            query(
                provider,
                {
                    "filter": {"sources": [source]},
                    "pageCursor": first["nextPageCursor"],
                },
            )
        assert (expired.value.status, expired.value.code) == (
            410,
            "SNAPSHOT_EXPIRED",
        )
    finally:
        call(provider.stop())
