import os
from pathlib import Path
import uuid

from fastapi.testclient import TestClient
import pytest

import app as app_module


DATABASE_URL = os.getenv("I3X_EVENTS_TEST_DATABASE_URL")
CATALOG = Path(__file__).resolve().parents[1] / "fixtures" / "manufacturing.json"

pytestmark = pytest.mark.skipif(
    not DATABASE_URL,
    reason="set I3X_EVENTS_TEST_DATABASE_URL for PostgreSQL event HTTP tests",
)


def test_catalog_publication_and_retrieval_http_contract():
    missing = object()
    original = app_module.config.get("events", missing)
    app_module.config["events"] = {
        "enabled": True,
        "provider": {
            "type": "postgres",
            "config": {
                "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
                "catalog_path": str(CATALOG),
            },
        },
    }
    try:
        with TestClient(app_module.app) as client:
            info = client.get("/info").json()["result"]
            assert info["capabilities"]["events"] == {
                "version": "0.4.0",
                "declarations": True,
                "publish": True,
                "payloadFilter": True,
                "replay": True,
                "resume": True,
                "stream": True,
            }

            response = client.get(
                "/eventtypes", params={"elementId": "conformance.BatchCompleted"}
            )
            assert response.status_code == 200
            type_results = response.json()["result"]
            assert {item["version"] for item in type_results} == {
                1,
                2,
            }
            assert all("baseType" not in item for item in type_results)
            pinned = client.get("/eventtypes", params={"elementId":"conformance.BatchCompleted","version":"2"})
            assert [item["version"] for item in pinned.json()["result"]] == [2]
            for invalid in ("1.5", "true", "1.0.0", "0", "2147483648"):
                rejected = client.get("/eventtypes", params={"version": invalid})
                assert rejected.status_code in (400, 422)

            declarations = client.get(
                "/eventdeclarations", params={"relatedElementId": "pump-101"}
            )
            assert declarations.status_code == 200
            assert declarations.json()["result"][0]["elementId"] == (
                "pump-101-machine-alarm"
            )

            event_id = f"urn:uuid:{uuid.uuid4()}"
            source = f"http-integration-{uuid.uuid4()}"
            event = {
                "eventId": event_id,
                "eventType": {
                    "elementId": "conformance.BatchCompleted",
                    "version": 2,
                },
                "source": source,
                "occurredAt": "2026-11-29T20:30:00Z",
                "declarationId": "demo-batch-completed",
                "payload": {
                    "batchNumber": 10,
                    "actualWeightLb": 2398.5,
                    "disposition": "Accepted",
                },
            }
            first = client.post("/events", json=event)
            assert first.status_code == 200
            assert first.json()["result"]["duplicate"] is False
            duplicate = client.post("/events", json=event)
            assert duplicate.status_code == 200
            assert duplicate.json()["result"]["duplicate"] is True

            retrieved = client.get(f"/events/{event_id}")
            assert retrieved.status_code == 200
            assert retrieved.json()["result"]["payload"] == event["payload"]
            assert retrieved.json()["result"]["recordedAt"] == (
                first.json()["result"]["recordedAt"]
            )

            history = client.post(
                "/events/query",
                json={
                    "filter": {
                        "sources": [source],
                        "predicates": [
                            {
                                "path": "/payload/actualWeightLb",
                                "operator": "gte",
                                "value": 2398.5,
                            }
                        ],
                    },
                    "timeBasis": "occurredAt",
                    "limit": 10,
                },
            )
            assert history.status_code == 200
            page = history.json()["result"]
            assert page["historyCoverage"] == "availableOnly"
            assert page["snapshotCursor"]
            assert [item["eventId"] for item in page["events"]] == [event_id]

            invalid_filter = client.post(
                "/events/query",
                json={
                    "filter": {
                        "predicates": [
                            {
                                "path": "/payload/actualWeightLb",
                                "operator": "in",
                                "value": 2398.5,
                            }
                        ]
                    }
                },
            )
            assert invalid_filter.status_code == 422
            assert invalid_filter.json()["responseDetail"]["code"] == "INVALID_FILTER"

            invalid_operator = client.post(
                "/events/query",
                json={
                    "filter": {
                        "predicates": [
                            {
                                "path": "/payload/actualWeightLb",
                                "operator": "matches",
                                "value": 2398.5,
                            }
                        ]
                    }
                },
            )
            assert invalid_operator.status_code == 422
            assert invalid_operator.json()["responseDetail"]["code"] == "INVALID_FILTER"

            conflict = {
                **event,
                "payload": {**event["payload"], "actualWeightLb": 1},
            }
            error = client.post("/events", json=conflict)
            assert error.status_code == 409
            assert error.json()["responseDetail"]["code"] == "EVENT_ID_CONFLICT"

            invalid_schema = {
                **event,
                "eventId": f"urn:uuid:{uuid.uuid4()}",
                "payload": {"batchNumber": 10},
            }
            error = client.post("/events", json=invalid_schema)
            assert error.status_code == 422
            assert error.json()["responseDetail"]["code"] == "INVALID_SCHEMA"

            malformed = {
                **event,
                "eventId": f"urn:uuid:{uuid.uuid4()}",
                "payload": [1, 2, 3],
            }
            error = client.post("/events", json=malformed)
            assert error.status_code == 400
            assert error.json()["responseDetail"]["code"] == "INVALID_REQUEST"

            missing_event = client.get(f"/events/urn:uuid:{uuid.uuid4()}")
            assert missing_event.status_code == 404
            assert missing_event.json()["responseDetail"]["code"] == "NOT_FOUND"
    finally:
        if original is missing:
            app_module.config.pop("events", None)
        else:
            app_module.config["events"] = original


def test_reliable_subscription_http_contract():
    missing = object()
    original = app_module.config.get("events", missing)
    app_module.config["events"] = {
        "enabled": True,
        "provider": {
            "type": "postgres",
            "config": {
                "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL",
                "catalog_path": str(CATALOG),
            },
        },
    }
    try:
        with TestClient(app_module.app) as client:
            client_id = f"http-subscription-{uuid.uuid4()}"
            source = f"http-delivery-{uuid.uuid4()}"
            created = client.post(
                "/eventsubscriptions",
                json={
                    "clientId": client_id,
                    "registrations": [
                        {
                            "registrationId": "production",
                            "filter": {"sources": [source]},
                        }
                    ],
                },
            )
            assert created.status_code == 200
            subscription = created.json()["result"]
            assert subscription["registrations"][0]["startCursor"]

            occurrence = {
                "eventId": f"urn:uuid:{uuid.uuid4()}",
                "eventType": {
                    "elementId": "conformance.BatchCompleted",
                    "version": 1,
                },
                "source": source,
                "occurredAt": "2026-11-29T22:00:00Z",
                "payload": {"batchNumber": 11, "actualWeightLb": 2400},
            }
            assert client.post("/events", json=occurrence).status_code == 200
            key = {
                "clientId": client_id,
                "subscriptionId": subscription["subscriptionId"],
            }
            delivered = client.post(
                "/eventsubscriptions/sync", json={**key, "limit": 10}
            )
            assert delivered.status_code == 200
            batch = delivered.json()["result"]["registrations"][0]
            assert batch["deliveries"][0]["event"]["eventId"] == occurrence["eventId"]

            acknowledged = client.post(
                "/eventsubscriptions/acknowledge",
                json={
                    **key,
                    "acknowledgments": [
                        {
                            "registrationId": "production",
                            "cursor": batch["checkpointCursor"],
                        }
                    ],
                },
            )
            assert acknowledged.status_code == 200
            assert acknowledged.json()["result"] is None
            assert (
                client.post("/eventsubscriptions/sync", json=key)
                .json()["result"]["registrations"][0]["deliveries"]
                == []
            )

            listed = client.post(
                "/eventsubscriptions/list", json={"clientId": client_id}
            )
            assert listed.status_code == 200
            assert listed.json()["result"][0]["subscriptionId"] == key["subscriptionId"]

            assert client.post("/eventsubscriptions/delete", json=key).status_code == 200
            missing_sync = client.post("/eventsubscriptions/sync", json=key)
            assert missing_sync.status_code == 404
            assert missing_sync.json()["responseDetail"]["code"] == "NOT_FOUND"
    finally:
        if original is missing:
            app_module.config.pop("events", None)
        else:
            app_module.config["events"] = original
