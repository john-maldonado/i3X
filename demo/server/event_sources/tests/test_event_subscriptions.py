import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import time
import uuid

import psycopg
import pytest

from event_sources.event_interface import EventProviderError
from event_sources.postgres.postgres_event_provider import PostgresEventProvider
from routers.event_subscriptions import SSE_RESPONSE_HEADERS, encode_sse_frame


DATABASE_URL = os.getenv("I3X_EVENTS_TEST_DATABASE_URL")
CATALOG = Path(__file__).resolve().parents[1] / "fixtures" / "manufacturing.json"
pytestmark = pytest.mark.skipif(
    not DATABASE_URL,
    reason="set I3X_EVENTS_TEST_DATABASE_URL for subscription integration tests",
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


def event(source, weight=2400, version="1.0.0"):
    payload = {"batchNumber": 9, "actualWeightLb": weight}
    if version == "2.0.0":
        payload["disposition"] = "Accepted"
    return {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {
            "elementId": "conformance.BatchCompleted",
            "version": version,
        },
        "source": source,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }


def publish(provider, value):
    return call(
        provider.publish_event(value, principal_id="subscription-test", scope_id="all")
    )


def create(provider, client_id, *registrations, scope="all"):
    return call(
        provider.create_subscription(
            {"clientId": client_id, "registrations": list(registrations)},
            principal_id="subscription-test",
            scope_id=scope,
        )
    )


def registration(registration_id, source, start=None, **filter_members):
    result = {
        "registrationId": registration_id,
        "filter": {"sources": [source], **filter_members},
    }
    if start is not None:
        result["start"] = start
    return result


def sync(provider, subscription, **extra):
    return call(
        provider.sync(
            {
                "clientId": subscription["clientId"],
                "subscriptionId": subscription["subscriptionId"],
                **extra,
            },
            principal_id="subscription-test",
            scope_id="all",
        )
    )


def acknowledge(provider, subscription, *items, scope="all"):
    return call(
        provider.acknowledge(
            {
                "clientId": subscription["clientId"],
                "subscriptionId": subscription["subscriptionId"],
                "acknowledgments": list(items),
            },
            principal_id="subscription-test",
            scope_id=scope,
        )
    )


def test_lifecycle_idempotent_registration_and_retired_identity(provider):
    client_id = f"lifecycle-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    subscription = create(provider, client_id)
    assert subscription["registrations"] == []

    request = {
        "clientId": client_id,
        "subscriptionId": subscription["subscriptionId"],
        "registration": registration("reg-1", source),
    }
    first = call(
        provider.register(
            request, principal_id="subscription-test", scope_id="all"
        )
    )
    equivalent = {
        **request,
        "registration": registration(
            "reg-1",
            source,
            start={"mode": "live"},
            includeDerivedTypes=False,
            predicates=[],
        ),
    }
    retry = call(
        provider.register(
            equivalent, principal_id="subscription-test", scope_id="all"
        )
    )
    assert retry == first

    listed = call(
        provider.list_subscriptions(
            client_id, principal_id="subscription-test", scope_id="all"
        )
    )
    assert listed[0]["registrations"] == [first]

    changed = {
        **request,
        "registration": registration("reg-1", source, eventTypeIds=[]),
    }
    with pytest.raises(EventProviderError) as conflict:
        call(
            provider.register(
                changed, principal_id="subscription-test", scope_id="all"
            )
        )
    assert (conflict.value.status, conflict.value.code) == (
        409,
        "REGISTRATION_CONFLICT",
    )

    call(
        provider.unregister(
            {
                "clientId": client_id,
                "subscriptionId": subscription["subscriptionId"],
                "registrationId": "reg-1",
            },
            principal_id="subscription-test",
            scope_id="all",
        )
    )
    with pytest.raises(EventProviderError) as retired:
        call(
            provider.register(
                request, principal_id="subscription-test", scope_id="all"
            )
        )
    assert (retired.value.status, retired.value.code) == (
        409,
        "REGISTRATION_RETIRED",
    )

    call(
        provider.delete_subscription(
            {
                "clientId": client_id,
                "subscriptionId": subscription["subscriptionId"],
            },
            principal_id="subscription-test",
            scope_id="all",
        )
    )
    assert (
        call(
            provider.list_subscriptions(
                client_id, principal_id="subscription-test", scope_id="all"
            )
        )
        == []
    )


def test_live_delivery_redelivery_and_cumulative_acknowledgment(provider):
    client_id = f"delivery-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    old = event(source)
    publish(provider, old)
    subscription = create(
        provider, client_id, registration("live", source)
    )
    values = [event(source) for _ in range(3)]
    for value in values:
        publish(provider, value)

    first = sync(provider, subscription, limit=2)["registrations"][0]
    assert [item["event"]["eventId"] for item in first["deliveries"]] == [
        values[0]["eventId"],
        values[1]["eventId"],
    ]
    repeated = sync(provider, subscription, limit=2)["registrations"][0]
    assert [item["event"]["eventId"] for item in repeated["deliveries"]] == [
        values[0]["eventId"],
        values[1]["eventId"],
    ]
    assert old["eventId"] not in {
        item["event"]["eventId"] for item in repeated["deliveries"]
    }

    call(provider.stop())
    call(provider.start())
    after_restart = sync(provider, subscription, limit=2)["registrations"][0]
    assert [item["event"]["eventId"] for item in after_restart["deliveries"]] == [
        values[0]["eventId"],
        values[1]["eventId"],
    ]

    acknowledge(
        provider,
        subscription,
        {"registrationId": "live", "cursor": after_restart["checkpointCursor"]},
    )
    last = sync(provider, subscription)["registrations"][0]
    assert [item["event"]["eventId"] for item in last["deliveries"]] == [
        values[2]["eventId"]
    ]
    acknowledge(
        provider,
        subscription,
        {"registrationId": "live", "cursor": last["checkpointCursor"]},
    )
    acknowledge(
        provider,
        subscription,
        {
            "registrationId": "live",
            "cursor": repeated["deliveries"][0]["cursor"],
        },
    )
    assert sync(provider, subscription)["registrations"][0]["deliveries"] == []


def test_acknowledgment_array_is_atomic(provider):
    client_id = f"atomic-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    subscription = create(
        provider,
        client_id,
        registration("one", source),
        registration("two", source),
    )
    value = event(source)
    publish(provider, value)
    batches = {
        batch["registrationId"]: batch
        for batch in sync(provider, subscription)["registrations"]
    }
    with pytest.raises(EventProviderError) as invalid:
        acknowledge(
            provider,
            subscription,
            {"registrationId": "one", "cursor": batches["one"]["checkpointCursor"]},
            {"registrationId": "two", "cursor": "fabricated"},
        )
    assert (invalid.value.status, invalid.value.code) == (
        422,
        "INVALID_ACKNOWLEDGMENT",
    )
    redelivered = {
        batch["registrationId"]: batch
        for batch in sync(provider, subscription)["registrations"]
    }
    assert all(
        batch["deliveries"][0]["event"]["eventId"] == value["eventId"]
        for batch in redelivered.values()
    )


def test_replay_future_guard_and_resume_across_subscription_deletion(provider):
    client_id = f"replay-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    before = event(source)
    receipt = publish(provider, before)
    replay = create(
        provider,
        client_id,
        registration(
            "replay",
            source,
            start={"mode": "replay", "recordedFrom": receipt["recordedAt"].isoformat()},
        ),
    )
    replay_batch = sync(provider, replay)["registrations"][0]
    assert replay_batch["deliveries"][0]["event"]["eventId"] == before["eventId"]
    replay_cursor = replay_batch["checkpointCursor"]
    acknowledge(
        provider,
        replay,
        {"registrationId": "replay", "cursor": replay_cursor},
    )
    call(
        provider.delete_subscription(
            {"clientId": client_id, "subscriptionId": replay["subscriptionId"]},
            principal_id="subscription-test",
            scope_id="all",
        )
    )
    after = event(source)
    publish(provider, after)
    resumed = create(
        provider,
        client_id,
        registration(
            "resumed",
            source,
            start={"mode": "resume", "cursor": replay_cursor},
        ),
    )
    resumed_batch = sync(provider, resumed)["registrations"][0]
    assert [item["event"]["eventId"] for item in resumed_batch["deliveries"]] == [
        after["eventId"]
    ]

    future_source = f"future-{uuid.uuid4()}"
    lower_bound = datetime.now(timezone.utc) + timedelta(seconds=0.5)
    future = create(
        provider,
        client_id,
        registration(
            "future",
            future_source,
            start={"mode": "replay", "recordedFrom": lower_bound.isoformat()},
        ),
    )
    too_early = event(future_source)
    publish(provider, too_early)
    early_batch = sync(provider, future)["registrations"][0]
    assert early_batch["deliveries"] == []
    acknowledge(
        provider,
        future,
        {"registrationId": "future", "cursor": early_batch["checkpointCursor"]},
    )
    call(provider.stop())
    time.sleep(0.55)
    call(provider.start())
    eligible = event(future_source)
    publish(provider, eligible)
    future_batch = sync(provider, future)["registrations"][0]
    assert [item["event"]["eventId"] for item in future_batch["deliveries"]] == [
        eligible["eventId"]
    ]
    assert too_early["eventId"] not in {
        item["event"]["eventId"] for item in future_batch["deliveries"]
    }


def test_cursor_filter_scope_and_purpose_are_enforced(provider):
    client_id = f"cursor-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    subscription = create(provider, client_id, registration("original", source))
    value = event(source)
    publish(provider, value)
    delivery = sync(provider, subscription)["registrations"][0]["deliveries"][0]

    with pytest.raises(EventProviderError) as filter_mismatch:
        create(
            provider,
            client_id,
            registration(
                "changed",
                source,
                start={"mode": "resume", "cursor": delivery["cursor"]},
                eventTypeIds=[],
            ),
        )
    assert (filter_mismatch.value.status, filter_mismatch.value.code) == (
        409,
        "CURSOR_FILTER_MISMATCH",
    )

    with pytest.raises(EventProviderError) as scope_mismatch:
        create(
            provider,
            client_id,
            registration(
                "scope",
                source,
                start={"mode": "resume", "cursor": delivery["cursor"]},
            ),
            scope="different",
        )
    assert (scope_mismatch.value.status, scope_mismatch.value.code) == (
        409,
        "CURSOR_SCOPE_MISMATCH",
    )

    snapshot = call(
        provider.query_events(
            {"filter": {"sources": [source]}},
            principal_id="subscription-test",
            scope_id="all",
        )
    )["snapshotCursor"]
    with pytest.raises(EventProviderError) as purpose:
        create(
            provider,
            client_id,
            registration(
                "snapshot",
                source,
                start={"mode": "resume", "cursor": snapshot},
            ),
        )
    assert (purpose.value.status, purpose.value.code) == (422, "INVALID_CURSOR")

    changed_scope = call(
        provider.sync(
            {
                "clientId": client_id,
                "subscriptionId": subscription["subscriptionId"],
            },
            principal_id="subscription-test",
            scope_id="different",
        )
    )["registrations"][0]
    assert changed_scope["error"]["responseDetail"]["code"] == (
        "CURSOR_SCOPE_MISMATCH"
    )

    with pytest.raises(EventProviderError) as ack_scope:
        acknowledge(
            provider,
            subscription,
            {
                "registrationId": "original",
                "cursor": delivery["cursor"],
            },
            scope="different",
        )
    assert (ack_scope.value.status, ack_scope.value.code) == (
        409,
        "CURSOR_SCOPE_MISMATCH",
    )

    assert (
        call(
            provider.list_subscriptions(
                client_id, principal_id="different-principal", scope_id="all"
            )
        )
        == []
    )
    with pytest.raises(EventProviderError) as hidden_subscription:
        call(
            provider.sync(
                {
                    "clientId": client_id,
                    "subscriptionId": subscription["subscriptionId"],
                },
                principal_id="different-principal",
                scope_id="all",
            )
        )
    assert (hidden_subscription.value.status, hidden_subscription.value.code) == (
        404,
        "NOT_FOUND",
    )

    with pytest.raises(EventProviderError) as principal_cursor:
        call(
            provider.create_subscription(
                {
                    "clientId": client_id,
                    "registrations": [
                        registration(
                            "principal",
                            source,
                            start={
                                "mode": "resume",
                                "cursor": delivery["cursor"],
                            },
                        )
                    ],
                },
                principal_id="different-principal",
                scope_id="all",
            )
        )
    assert (principal_cursor.value.status, principal_cursor.value.code) == (
        409,
        "CURSOR_SCOPE_MISMATCH",
    )


def test_delivery_lease_conflict_is_explicit(provider):
    client_id = f"lease-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    subscription = create(provider, client_id, registration("lease", source))
    lock_key = "i3x-events:" + subscription["subscriptionId"]
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_lock(hashtextextended(%s, 0))", (lock_key,)
            )
        with pytest.raises(EventProviderError) as conflict:
            sync(provider, subscription)
        assert (conflict.value.status, conflict.value.code) == (
            409,
            "DELIVERY_CONFLICT",
        )


def test_retention_gap_halts_only_affected_registration(provider):
    client_id = f"gap-{uuid.uuid4()}"
    source = f"source-{uuid.uuid4()}"
    subscription = create(provider, client_id, registration("gap", source))
    publish(provider, event(source))
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "UPDATE i3x_events.stream_head SET trimmed_through = last_position "
                    "WHERE singleton = true"
                )
            batch = sync(provider, subscription)["registrations"][0]
            assert batch["error"]["responseDetail"]["code"] == "HISTORY_UNAVAILABLE"

            with pytest.raises(EventProviderError) as rejected:
                create(
                    provider,
                    client_id,
                    registration(
                        "reject",
                        source,
                        start={
                            "mode": "replay",
                            "recordedFrom": "1900-01-01T00:00:00Z",
                        },
                    ),
                )
            assert (rejected.value.status, rejected.value.code) == (
                410,
                "HISTORY_UNAVAILABLE",
            )

            accepted = create(
                provider,
                client_id,
                registration(
                    "accepted",
                    source,
                    start={
                        "mode": "replay",
                        "recordedFrom": "1900-01-01T00:00:00Z",
                        "onHistoryGap": "earliestAvailable",
                    },
                ),
            )
            assert accepted["registrations"][0]["historyGapAccepted"] is True
        finally:
            with connection.cursor() as cursor:
                cursor.execute(
                    "UPDATE i3x_events.stream_head SET trimmed_through = 0 "
                    "WHERE singleton = true"
                )


def test_sse_multiplexes_dynamic_registrations_and_reconnects_from_ack(provider):
    async def scenario():
        client_id = f"sse-{uuid.uuid4()}"
        first_source = f"first-{uuid.uuid4()}"
        second_source = f"second-{uuid.uuid4()}"
        subscription = await provider.create_subscription(
            {
                "clientId": client_id,
                "registrations": [registration("first", first_source)],
            },
            principal_id="subscription-test",
            scope_id="all",
        )
        key = {
            "clientId": client_id,
            "subscriptionId": subscription["subscriptionId"],
        }
        frames = await provider.stream(
            key, principal_id="subscription-test", scope_id="all"
        )

        async def next_delivery(iterator, registration_id):
            while True:
                frame = await asyncio.wait_for(iterator.__anext__(), timeout=3)
                if (
                    frame["event"] == "industrial-event"
                    and frame["data"]["registrationId"] == registration_id
                ):
                    return frame["data"]

        try:
            initial = await asyncio.wait_for(frames.__anext__(), timeout=3)
            assert initial["event"] == "checkpoint"

            with pytest.raises(EventProviderError) as conflict:
                await provider.sync(
                    key, principal_id="subscription-test", scope_id="all"
                )
            assert (conflict.value.status, conflict.value.code) == (
                409,
                "DELIVERY_CONFLICT",
            )
            with pytest.raises(EventProviderError) as second_stream:
                await provider.stream(
                    key, principal_id="subscription-test", scope_id="all"
                )
            assert second_stream.value.code == "DELIVERY_CONFLICT"

            first_event = event(first_source)
            await provider.publish_event(
                first_event, principal_id="subscription-test", scope_id="all"
            )
            first_delivery = await next_delivery(frames, "first")
            assert first_delivery["event"]["eventId"] == first_event["eventId"]

            await provider.register(
                {
                    **key,
                    "registration": registration("second", second_source),
                },
                principal_id="subscription-test",
                scope_id="all",
            )
            second_event = event(second_source)
            await provider.publish_event(
                second_event, principal_id="subscription-test", scope_id="all"
            )
            second_delivery = await next_delivery(frames, "second")
            assert second_delivery["event"]["eventId"] == second_event["eventId"]

            await provider.acknowledge(
                {
                    **key,
                    "acknowledgments": [
                        {
                            "registrationId": "first",
                            "cursor": first_delivery["cursor"],
                        },
                        {
                            "registrationId": "second",
                            "cursor": second_delivery["cursor"],
                        },
                    ],
                },
                principal_id="subscription-test",
                scope_id="all",
            )
        finally:
            await frames.aclose()

        reconnected = await provider.stream(
            key, principal_id="subscription-test", scope_id="all"
        )
        try:
            next_event = event(first_source)
            await provider.publish_event(
                next_event, principal_id="subscription-test", scope_id="all"
            )
            delivery = await next_delivery(reconnected, "first")
            assert delivery["event"]["eventId"] == next_event["eventId"]
        finally:
            await reconnected.aclose()

    asyncio.run(scenario())


def test_sse_frame_encoding_uses_named_event_and_json_data():
    frame = encode_sse_frame(
        {
            "event": "checkpoint",
            "data": {"registrationId": "reg-1", "cursor": "opaque"},
        }
    )
    assert frame == (
        'event: checkpoint\n'
        'data: {"registrationId":"reg-1","cursor":"opaque"}\n\n'
    )
    assert SSE_RESPONSE_HEADERS["Content-Encoding"] == "identity"
