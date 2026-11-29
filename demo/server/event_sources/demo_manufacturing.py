"""Reproducible synthetic manufacturing demo for Industrial Events v0.4."""

import argparse
from datetime import datetime, timezone
import json
import os
import time
import uuid

import requests


class DemoAPI:
    def __init__(self, base_url: str, token_env: str):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        token = os.getenv(token_env)
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"

    def call(self, method: str, path: str, body=None):
        response = self.session.request(
            method,
            self.base_url + path,
            json=body,
            timeout=15,
        )
        try:
            envelope = response.json()
        except ValueError as error:
            raise RuntimeError(
                f"{method} {path} returned non-JSON HTTP {response.status_code}"
            ) from error
        if response.status_code != 200 or not envelope.get("success"):
            raise RuntimeError(
                f"{method} {path} failed: HTTP {response.status_code} "
                f"{json.dumps(envelope, ensure_ascii=False)}"
            )
        return envelope["result"]

    def post(self, path: str, body):
        return self.call("POST", path, body)


def occurrence(source: str, batch_number: int, weight: float):
    return {
        "eventId": f"urn:uuid:{uuid.uuid4()}",
        "eventType": {
            "elementId": "conformance.BatchCompleted",
            "version": "2.0.0",
        },
        "source": source,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        "declarationId": "demo-batch-completed",
        "payload": {
            "batchNumber": batch_number,
            "actualWeightLb": weight,
            "disposition": "Accepted",
        },
    }


def run_demo(api: DemoAPI, timeout_seconds: float = 10.0):
    info = api.call("GET", "/info")
    capabilities = info.get("capabilities", {}).get("events")
    if capabilities is None:
        raise RuntimeError("Server does not advertise Industrial Events")
    if not capabilities.get("publish") or not capabilities.get("replay"):
        raise RuntimeError("Demo requires publication and replay capabilities")

    source = f"synthetic-packaging-line-{uuid.uuid4()}"
    client_id = f"manufacturing-demo-{uuid.uuid4()}"
    subscription = api.post(
        "/eventsubscriptions",
        {
            "clientId": client_id,
            "displayName": "Synthetic packaging line demonstration",
            "registrations": [
                {
                    "registrationId": "live-batches",
                    "filter": {
                        "eventTypeIds": ["conformance.BatchCompleted"],
                        "sources": [source],
                    },
                }
            ],
        },
    )
    key = {
        "clientId": client_id,
        "subscriptionId": subscription["subscriptionId"],
    }
    try:
        events = [
            occurrence(source, 1001, 2398.5),
            occurrence(source, 1002, 2401.2),
            occurrence(source, 1003, 2400.0),
        ]
        receipts = [api.post("/events", event) for event in events]

        expected = {event["eventId"] for event in events}
        delivered = {}
        checkpoint = None
        deadline = time.monotonic() + timeout_seconds
        while expected - delivered.keys() and time.monotonic() < deadline:
            batch = api.post("/eventsubscriptions/sync", {**key, "limit": 100})
            registration_batch = next(
                item
                for item in batch["registrations"]
                if item["registrationId"] == "live-batches"
            )
            checkpoint = registration_batch["checkpointCursor"]
            for delivery in registration_batch["deliveries"]:
                delivered[delivery["event"]["eventId"]] = delivery
            if expected - delivered.keys():
                time.sleep(0.1)
        missing = expected - delivered.keys()
        if missing:
            raise RuntimeError(f"Timed out waiting for deliveries: {sorted(missing)}")

        api.post(
            "/eventsubscriptions/acknowledge",
            {
                **key,
                "acknowledgments": [
                    {
                        "registrationId": "live-batches",
                        "cursor": checkpoint,
                    }
                ],
            },
        )

        history = api.post(
            "/events/query",
            {
                "filter": {
                    "sources": [source],
                    "predicates": [
                        {
                            "path": "/payload/actualWeightLb",
                            "operator": "gte",
                            "value": 2400,
                        }
                    ],
                },
                "timeBasis": "recordedAt",
                "limit": 100,
            },
        )

        replay = api.post(
            "/eventsubscriptions/register",
            {
                **key,
                "registration": {
                    "registrationId": "replay-batches",
                    "filter": {
                        "eventTypeIds": ["conformance.BatchCompleted"],
                        "sources": [source],
                    },
                    "start": {
                        "mode": "replay",
                        "recordedFrom": receipts[0]["recordedAt"],
                    },
                },
            },
        )
        replay_batch = api.post(
            "/eventsubscriptions/sync", {**key, "limit": 100}
        )
        replayed = next(
            item
            for item in replay_batch["registrations"]
            if item["registrationId"] == replay["registrationId"]
        )["deliveries"]

        return {
            "source": source,
            "publishedEventIds": [event["eventId"] for event in events],
            "liveDeliveryCount": len(delivered),
            "historyAtOrAbove2400Lb": [
                event["eventId"] for event in history["events"]
            ],
            "historyCoverage": history["historyCoverage"],
            "replayDeliveryCount": len(replayed),
        }
    finally:
        try:
            api.post("/eventsubscriptions/delete", key)
        finally:
            api.session.close()


def main():
    parser = argparse.ArgumentParser(
        description="Publish, query, replay, and acknowledge synthetic batch events"
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument(
        "--token-env",
        default="I3X_DEMO_TOKEN",
        help="environment variable containing an optional bearer token",
    )
    parser.add_argument("--timeout", type=float, default=10.0)
    arguments = parser.parse_args()
    summary = run_demo(
        DemoAPI(arguments.base_url, arguments.token_env),
        timeout_seconds=arguments.timeout,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
