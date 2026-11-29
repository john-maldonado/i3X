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
            assert "events" not in info["capabilities"]

            response = client.get(
                "/eventtypes", params={"elementId": "conformance.BatchCompleted"}
            )
            assert response.status_code == 200
            type_results = response.json()["result"]
            assert {item["version"] for item in type_results} == {
                "1.0.0",
                "2.0.0",
            }
            assert all("baseType" not in item for item in type_results)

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
                    "version": "2.0.0",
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
