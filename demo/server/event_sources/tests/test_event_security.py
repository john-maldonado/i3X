"""HTTP and PostgreSQL tests for uniform and restricted Industrial Events access."""

from dataclasses import replace
from datetime import datetime, timezone
import json
import os
import secrets
import socket
import threading
import time
import uuid

import pytest
import requests
import uvicorn
from fastapi.testclient import TestClient

import app as server
from event_sources.auth_http import configure_security
from event_sources.security import EventAccess, EventScope


TYPE = "conformance.BatchCompleted"
VISIBLE = "conformance.mount.mixer1"
HIDDEN = "conformance.mount.mixer2"
SHARED = "conformance.mount.shared"


def test_core_and_event_authentication_and_https(monkeypatch):
    monkeypatch.setattr(server.app.state, "http_security", (lambda request: None, True))
    with TestClient(server.app, base_url="https://testserver") as client:
        assert client.get("/info").status_code == 200
        assert client.get("/namespaces").status_code == 401
        assert client.get("/eventtypes").json()["responseDetail"]["code"] == "UNAUTHENTICATED"
        assert client.get("http://testserver/objects").status_code == 403


def test_uniform_fixture_credentials_and_scope_equality(monkeypatch):
    fixture, tls = configure_security({"authenticator": "event_sources.tests.auth_fixture:authenticate"})
    assert tls
    credential = secrets.token_urlsafe()
    monkeypatch.setenv("I3X_TEST_TOKEN", credential)
    from starlette.requests import Request

    request = Request({"type": "http", "headers": [(b"authorization", ("Bearer " + credential).encode())]})
    assert fixture(request) == EventAccess("conformance-primary")
    assert EventScope(objects={"b", "a"}).key() == EventScope(objects={"a", "b"}).key()
    assert EventScope(objects=set()).key() != EventScope().key()


@pytest.fixture
def secured_server(monkeypatch):
    if not os.getenv("I3X_EVENTS_TEST_DATABASE_URL"):
        pytest.skip("set I3X_EVENTS_TEST_DATABASE_URL for authenticated PostgreSQL delivery tests")

    policies = {}
    keys = {name: secrets.token_urlsafe() for name in ("producer", "operator")}
    for name in keys:
        policies[keys[name]] = EventAccess(name)

    def authenticate_request(request):
        auth = request.headers.get("Authorization", "")
        return policies.get(auth.removeprefix("Bearer ")) if auth.startswith("Bearer ") else None

    monkeypatch.setattr(server.app.state, "http_security", (authenticate_request, False))
    catalog = "event_sources/fixtures/manufacturing.json"
    monkeypatch.setitem(server.config, "events", {
        "enabled": True,
        "provider": {"type": "postgres", "config": {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL", "catalog_path": catalog,
            "stream_poll_seconds": .05,
        }},
    })
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        config = uvicorn.Config(server.app, log_level="warning", access_log=False, timeout_graceful_shutdown=2)
        service = uvicorn.Server(config)
        thread = threading.Thread(target=service.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not service.started and thread.is_alive() and time.monotonic() < deadline:
                time.sleep(.05)
            assert service.started, "Disposable authenticated API did not start"
            base = f"http://127.0.0.1:{listener.getsockname()[1]}"

            def call(who, method, path, **kwargs):
                return requests.request(method, base + path, headers={"Authorization": "Bearer " + keys[who]},
                                        timeout=5, **kwargs)

            def grant(who, policy):
                policies[keys[who]] = EventAccess(who, policy) if policy is not None else None

            yield call, grant
        finally:
            service.should_exit = True
            thread.join(8)
            assert not thread.is_alive()


def occurrence(source, **extra):
    return {"eventType": {"elementId": TYPE, "version": 1}, "eventId": uuid.uuid4().hex,
            "source": source, "occurredAt": datetime.now(timezone.utc).isoformat(),
            "payload": {"batchNumber": 4, "actualWeightLb": 23}, **extra}


def subscribe(call, source, who="operator", client=None):
    client = client or "security-" + uuid.uuid4().hex
    r = call(who, "POST", "/eventsubscriptions", json={"clientId": client,
             "registrations": [{"registrationId": "batches", "filter": {"sources": [source]}}]})
    r.raise_for_status()
    return {"clientId": client, "subscriptionId": r.json()["result"]["subscriptionId"]}


@pytest.mark.parametrize("restricted", [False, True], ids=["uniform", "restricted"])
def test_principals_share_records_and_isolate_subscription_state(secured_server, restricted):
    call, grant = secured_server
    source = uuid.uuid4().hex
    if restricted:
        for who in ("producer", "operator"):
            grant(who, EventScope(sources={source}, event_types={TYPE}))
    operator = subscribe(call, source)
    producer = subscribe(call, source, "producer", operator["clientId"])
    event = occurrence(source)
    call("producer", "POST", "/events", json=event).raise_for_status()
    for who, key, other in (("producer", producer, operator), ("operator", operator, producer)):
        catalog = call(who, "GET", "/eventtypes", params={"elementId": TYPE}).json()["result"]
        assert catalog and all(t["elementId"] == TYPE for t in catalog)
        assert call(who, "GET", "/events/" + event["eventId"]).json()["result"]["source"] == source
        batch = call(who, "POST", "/eventsubscriptions/sync", json=key).json()["result"]
        assert batch["registrations"][0]["deliveries"][0]["event"]["eventId"] == event["eventId"]
        other_user = "operator" if who == "producer" else "producer"
        cursor = batch["registrations"][0]["deliveries"][0]["cursor"]
        resume = {"registrationId":"resume", "filter":{"sources":[source]},
                  "start":{"mode":"resume","cursor":cursor}}
        rejected = call(other_user, "POST", "/eventsubscriptions", json={
            "clientId": other["clientId"], "registrations":[resume]})
        assert rejected.status_code == 409
        assert rejected.json()["responseDetail"]["code"] == "CURSOR_SCOPE_MISMATCH"
        assert call(who, "POST", "/eventsubscriptions/sync", json=other).status_code == 404
        assert call(who, "POST", "/eventsubscriptions/delete", json=other).status_code == 404
    for who, key in (("operator", operator), ("producer", producer)):
        call(who, "POST", "/eventsubscriptions/delete", json=key).raise_for_status()


def test_restricted_mounts_operations_and_history(secured_server):
    call, grant = secured_server
    source = uuid.uuid4().hex
    policy = EventScope(objects={VISIBLE}, declarations={SHARED}, event_types={TYPE}, sources={source})
    grant("operator", policy)
    for params in ({}, {"declarationId": SHARED}, {"relatedElementId": VISIBLE}):
        r = call("operator", "GET", "/eventdeclarations", params=params)
        assert [d["elementId"] for d in r.json()["result"]] == [SHARED]
        assert [ref["targetElementId"] for ref in r.json()["result"][0]["references"]] == [VISIBLE]
    assert call("operator", "GET", "/eventdeclarations", params={"relatedElementId": HIDDEN}).json()["result"] == []
    assert {t["elementId"] for t in call("operator", "GET", "/eventtypes").json()["result"]} == {TYPE}
    inherited = "conformance.mount.mixer2-completed"
    grant("operator", replace(policy, declarations={inherited}, object_types=set()))
    context = call("operator", "GET", "/eventdeclarations", params={"declarationId": inherited}).json()["result"]
    assert all("instanceElementId" not in d and "inheritedFrom" not in d and not d["references"] for d in context)
    grant("operator", policy)
    client = "restricted-" + uuid.uuid4().hex
    created = call("operator", "POST", "/eventsubscriptions", json={
        "clientId": client, "registrations": [{"registrationId": rid, "filter": {
            "sources": [source], "relatedElementIds": [obj]}} for rid, obj in (("visible", VISIBLE), ("hidden", HIDDEN))]})
    key = {"clientId": client, "subscriptionId": created.json()["result"]["subscriptionId"]}
    event = occurrence(source, declarationId=SHARED, references=[
        {"relationshipTypeElementId": "DeclaredAt", "targetElementId": obj} for obj in (VISIBLE, HIDDEN)])
    assert call("operator", "POST", "/events", json=event).status_code == 403
    assert call("producer", "POST", "/events", json=event).status_code == 200
    other = occurrence(uuid.uuid4().hex)
    assert call("producer", "POST", "/events", json=other).status_code == 200
    assert call("operator", "GET", "/events/" + other["eventId"]).status_code == 404
    got = call("operator", "GET", "/events/" + event["eventId"]).json()["result"]
    assert got["references"] == event["references"][:1]
    sync = call("operator", "POST", "/eventsubscriptions/sync", json=key).json()["result"]["registrations"]
    deliveries = {r["registrationId"]: r["deliveries"] for r in sync}
    assert deliveries["hidden"] == []
    assert [d["event"]["references"] for d in deliveries["visible"]] == [event["references"][:1]]
    call("operator", "POST", "/eventsubscriptions/delete", json=key).raise_for_status()
    for obj, count in [(VISIBLE, 1), (HIDDEN, 0)]:
        q = {"filter": {"sources": [source], "relatedElementIds": [obj]}}
        matches = call("operator", "POST", "/events/query", json=q).json()["result"]["events"]
        assert len(matches) == count
        assert all(m["references"] == event["references"][:1] for m in matches)
    grant("operator", replace(policy, operations=set()))
    for method, path in (("GET", "/eventtypes"), ("GET", "/eventdeclarations"),
                         ("GET", "/events/" + event["eventId"]), ("POST", "/events"), ("POST", "/events/query"),
                         ("POST", "/eventsubscriptions"), ("POST", "/eventsubscriptions/sync"),
                         ("POST", "/eventsubscriptions/stream"), ("POST", "/eventsubscriptions/delete"),
                         ("POST", "/eventsubscriptions/list"), ("POST", "/eventsubscriptions/register"),
                         ("POST", "/eventsubscriptions/unregister"), ("POST", "/eventsubscriptions/acknowledge")):
        assert call("operator", method, path, json={}).status_code == 403


@pytest.mark.parametrize("restricted", [False, True])
def test_recheck_revoked_unacknowledged_deliveries_and_active_stream(secured_server, restricted):
    call, grant = secured_server
    source = uuid.uuid4().hex
    policy = EventScope(sources={source}) if restricted else EventScope()
    grant("operator", policy)
    key = subscribe(call, source)
    first = occurrence(source)
    assert call("producer", "POST", "/events", json=first).status_code == 200
    batch = call("operator", "POST", "/eventsubscriptions/sync", json=key).json()["result"]
    issued = batch["registrations"][0]["deliveries"][0]
    assert issued["event"]["eventId"] == first["eventId"]
    with call("operator", "POST", "/eventsubscriptions/stream", json=key, stream=True) as connection:
        connection.raise_for_status()
        lines = connection.iter_lines(chunk_size=1)
        for line in lines:
            if line.startswith(b"data: ") and json.loads(line[6:]).get("event"):
                assert json.loads(line[6:])["event"]["eventId"] == first["eventId"]
                break
        else:
            pytest.fail("Stream omitted the unacknowledged event")
        grant("operator", EventScope(sources=set()) if restricted else None)
        second = occurrence(source)
        assert call("producer", "POST", "/events", json=second).status_code == 200
        assert not any(second["eventId"].encode() in line for line in lines)
    sync = call("operator", "POST", "/eventsubscriptions/sync", json=key)
    if restricted:
        error = sync.json()["result"]["registrations"][0]["error"]["responseDetail"]
        assert error["code"] == "CURSOR_SCOPE_MISMATCH"
        resumed = call("operator", "POST", "/eventsubscriptions", json={
            "clientId": uuid.uuid4().hex, "registrations": [{"registrationId": "batches", "filter": {"sources": [source]},
            "start": {"mode": "resume", "cursor": issued["cursor"]}}]})
        assert resumed.status_code == 409 and resumed.json()["responseDetail"]["code"] == "CURSOR_SCOPE_MISMATCH"
    else:
        assert sync.status_code == 401
    grant("operator", policy)
    assert call("operator", "POST", "/eventsubscriptions/delete", json=key).status_code == 200
