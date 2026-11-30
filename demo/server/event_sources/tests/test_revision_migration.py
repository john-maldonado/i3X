"""Exercise the real upgrade from 004 on a populated, disposable database."""

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.types.json import Jsonb
import pytest

from event_sources.filtering import canonicalize_filter, fingerprint
from event_sources.event_interface import EventProviderError
from event_sources.postgres.postgres_event_provider import PostgresEventProvider


SQL = Path(__file__).resolve().parents[1] / "postgres" / "sql"
ADMIN = os.getenv("I3X_EVENTS_TEST_MIGRATION_ADMIN_URL")
pytestmark = pytest.mark.skipif(
    not ADMIN, reason="disposable PostgreSQL database creation requires opt-in"
)


@pytest.fixture
def database():
    name = "revision_test_" + uuid4().hex
    with psycopg.connect(ADMIN, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with psycopg.connect(
                make_conninfo(ADMIN, dbname=name), autocommit=True
            ) as db:
                for path in sorted(SQL.glob("00[1-4]_*.sql")):
                    db.execute(path.read_text(encoding="utf-8"))
                db.execute("SET search_path=i3x_events,public")
                yield db
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def test_upgrade_retains_occurrence_receipt_pins_and_issued_positions(
    database, monkeypatch
):
    db = database
    now = datetime.now(timezone.utc)
    for name in ("Alarm", "Child"):
        db.execute(
            "INSERT INTO event_type VALUES (%s,'urn:synthetic',%s)", (name, name)
        )
    for label in ("1.10.0", "1.2.0"):
        db.execute(
            "INSERT INTO event_type_version VALUES ('Alarm',%s,'Alarm',false,NULL,NULL,'{}')",
            (label,),
        )
    db.execute(
        "INSERT INTO event_type_version VALUES ('Child','8.0.0','Child',false,'Alarm','1.10.0','{}')"
    )
    db.execute(
        "INSERT INTO declaration(element_id,display_name,event_type_id,status) VALUES ('d','D','Alarm','active')"
    )
    db.execute("INSERT INTO declaration_version VALUES ('d','Alarm','1.10.0')")
    event = dict(
        eventId="legacy",
        eventType={"elementId": "Alarm", "version": "1.10.0"},
        payload={"version": "1.10.0"},
        source="test",
        occurredAt=now.isoformat().replace("+00:00", "Z"),
        declarationId="d",
    )
    db.execute(
        "INSERT INTO publication_receipt VALUES ('legacy',1,%s,%s)", (now, Jsonb(event))
    )
    db.execute(
        "INSERT INTO event_log(position,event_id,event_type_id,event_version,occurred_at,recorded_at,"
        "source,payload,declaration_id) VALUES (1,'legacy','Alarm','1.10.0',%s,%s,'test',%s,'d')",
        (now, now, Jsonb(event["payload"])),
    )
    stream = db.execute(
        "UPDATE stream_head SET last_position=1,last_recorded_at=%s RETURNING stream_id",
        (now,),
    ).fetchone()[0]
    sub = db.execute(
        "INSERT INTO subscription(principal_id,client_id) VALUES ('reader','client') RETURNING subscription_id"
    ).fetchone()[0]
    pins = [
        {"elementId": "Alarm", "version": version} for version in ("1.10.0", "1.2.0")
    ]
    wire = {"typeVersions": pins, "sources": ["café"]}
    canonical = {**canonicalize_filter({"sources": ["café"]}), "typeVersions": pins}
    old_hash = fingerprint(canonical)
    for token, purpose, selector in (
        ("issued", "consumption", old_hash),
        ("standalone", "consumption", "unrecoverable"),
        ("page", "page", old_hash),
        ("snapshot", "snapshot", old_hash),
    ):
        db.execute(
            "INSERT INTO cursor_token(token,purpose,stream_id,scope_fingerprint,filter_fingerprint,"
            "query_fingerprint,claims_json) VALUES (%s,%s,%s,'scope',%s,'','{\"position\":1}')",
            (token, purpose, stream, selector),
        )
    db.execute(
        "INSERT INTO registration(subscription_id,registration_id,canonical_filter,filter_fingerprint,"
        "scope_fingerprint,original_start,start_position,ack_position,wire_filter,start_cursor,acknowledged_cursor) "
        "VALUES (%s,'r',%s,%s,'scope','{}',0,1,%s,'issued','issued')",
        (sub, Jsonb(canonical), old_hash, Jsonb(wire)),
    )
    future_wire = {"typeVersions": [{"elementId": "Alarm", "version": "future"}]}
    future_canonical = {**canonicalize_filter({}), **future_wire}
    future_hash = fingerprint(future_canonical)
    db.execute(
        "INSERT INTO cursor_token(token,purpose,stream_id,scope_fingerprint,filter_fingerprint,"
        "query_fingerprint,claims_json) VALUES ('future-token','consumption',%s,'scope',%s,'','{}')",
        (stream, future_hash),
    )
    db.execute(
        "INSERT INTO registration(subscription_id,registration_id,canonical_filter,filter_fingerprint,"
        "scope_fingerprint,original_start,start_position,ack_position,wire_filter,start_cursor,acknowledged_cursor) "
        "VALUES (%s,'future',%s,%s,'scope','{}',0,0,%s,'future-token','future-token')",
        (sub, Jsonb(future_canonical), future_hash, Jsonb(future_wire)),
    )
    digest = hashlib.sha256(b"issued").hexdigest()
    db.execute(
        "INSERT INTO issued_position(subscription_id,registration_id,cursor_digest,position) "
        "VALUES (%s,'r',%s,1)",
        (sub, digest),
    )
    scope = fingerprint(["event-scope", str(stream), "reader", "test"])
    db.execute("UPDATE registration SET scope_fingerprint=%s", (scope,))
    db.execute("UPDATE cursor_token SET scope_fingerprint=%s", (scope,))
    db.execute((SQL / "005_integer_revisions.sql").read_text())
    assert db.execute(
        "SELECT element_id,legacy_version,revision FROM legacy_revision_map ORDER BY element_id,revision"
    ).fetchall() == [
        ("Alarm", "1.2.0", 1),
        ("Alarm", "1.10.0", 2),
        ("Alarm", "future", 3),
        ("Child", "8.0.0", 1),
    ]
    assert db.execute(
        "SELECT event_version,position,recorded_at,payload FROM event_log"
    ).fetchone() == (2, 1, now, event["payload"])
    assert db.execute("SELECT original_request FROM publication_receipt").fetchone()[
        0
    ] == {**event, "eventType": {"elementId": "Alarm", "version": 2}}
    assert db.execute(
        "SELECT base_version FROM event_type_version WHERE element_id='Child'"
    ).fetchone() == (2,)
    assert db.execute("SELECT version FROM declaration_version").fetchone() == (2,)
    wire["typeVersions"] = [{"elementId": "Alarm", "version": v} for v in (2, 1)]
    current = canonicalize_filter(wire)
    assert db.execute(
        "SELECT wire_filter,canonical_filter,filter_fingerprint,ack_position,acknowledged_cursor "
        "FROM registration WHERE registration_id='r'"
    ).fetchone() == (wire, current, fingerprint(current), 1, "issued")
    assert db.execute(
        "SELECT cursor_digest,position FROM issued_position"
    ).fetchone() == (digest, 1)
    assert db.execute(
        "SELECT filter_fingerprint,expires_at FROM cursor_token WHERE token='issued'"
    ).fetchone() == (fingerprint(current), None)
    assert db.execute(
        "SELECT count(*) FROM cursor_token WHERE expires_at<=now()"
    ).fetchone() == (4,)
    assert db.execute(
        "SELECT status FROM registration WHERE registration_id='future'"
    ).fetchone() == ("gap",)

    # Resume and retry through the same provider operations as an upgraded client.
    for script in sorted(SQL.glob("00[6-7]_*.sql")):
        db.execute(script.read_text())
    monkeypatch.setenv("I3X_DISPOSABLE_MIGRATION_DSN", db.info.dsn)
    provider = PostgresEventProvider({"dsn_env": "I3X_DISPOSABLE_MIGRATION_DSN"})
    actor = {"principal_id": "reader", "scope_id": "test"}
    run = asyncio.run
    run(provider.start())
    try:
        retained = run(provider.get_event("legacy", **actor))
        assert retained["eventType"] == {"elementId": "Alarm", "version": 2}
        retry = run(
            provider.publish_event(
                {**event, "eventType": retained["eventType"]}, **actor
            )
        )
        assert retry == {"eventId": "legacy", "recordedAt": now, "duplicate": True}
        for token, selector in (
            ("issued", wire),
            ("future-token", {"typeVersions": [{"elementId": "Alarm", "version": 3}]}),
            ("standalone", {}),
        ):
            request = {
                "clientId": "migrated-client",
                "registrations": [
                    {
                        "registrationId": "r",
                        "filter": selector,
                        "start": {"mode": "resume", "cursor": token},
                    }
                ],
            }
            if token == "issued":
                resumed = run(provider.create_subscription(request, **actor))
                assert resumed["registrations"][0]["startCursor"] == token
            else:
                with pytest.raises(EventProviderError) as error:
                    run(provider.create_subscription(request, **actor))
                assert (error.value.status, error.value.code) == (410, "CURSOR_EXPIRED")
        with pytest.raises(EventProviderError) as page:
            run(provider.query_events({"pageCursor": "page"}, **actor))
        assert (page.value.status, page.value.code) == (410, "SNAPSHOT_EXPIRED")
    finally:
        run(provider.stop())


def test_retention_gap_uses_snapshot_scope_and_acceptance_context(
    database, monkeypatch
):
    db = database
    for script in sorted(SQL.glob("00[5-7]_*.sql")):
        db.execute(script.read_text())
    monkeypatch.setenv("I3X_DISPOSABLE_HISTORY_DSN", db.info.dsn)
    provider = PostgresEventProvider(
        {
            "dsn_env": "I3X_DISPOSABLE_HISTORY_DSN",
            "catalog_path": str(SQL.parents[1] / "fixtures" / "manufacturing.json"),
        }
    )
    actor = {"principal_id": "migration-test", "scope_id": "test"}
    run = asyncio.run
    run(provider.start())
    try:
        now = datetime.now(timezone.utc)
        for seq in range(3):
            event = {
                "eventId": str(seq),
                "eventType": {"elementId": "conformance.BatchCompleted", "version": 1},
                "declarationId": "conformance.mount.cell-completed",
                "occurredAt": now.isoformat(),
                "source": "lab",
                "payload": {"batchNumber": seq, "actualWeightLb": 2500},
            }
            run(provider.publish_event(event, **actor))
        for_query = {
            "filter": {"relatedElementIds": ["conformance.mount.cell"]},
            "limit": 1,
            "startTime": (now - timedelta(days=1)).isoformat(),
            "endTime": (now + timedelta(days=1)).isoformat(),
        }
        pages = []
        for basis in ("occurredAt", "recordedAt"):
            q = {**for_query, "timeBasis": basis}
            pages.append((q, run(provider.query_events(q, **actor))["nextPageCursor"]))
        with db.transaction():
            db.execute("SELECT last_position FROM stream_head FOR UPDATE")
            db.execute("DELETE FROM event_log WHERE position<=2")
            db.execute("UPDATE stream_head SET trimmed_through=2")
        for q, cursor in pages:
            for request in (q, {**q, "pageCursor": cursor}):
                with pytest.raises(EventProviderError) as lost:
                    run(provider.query_events(request, **actor))
                assert (lost.value.status, lost.value.code) == (
                    410,
                    "HISTORY_UNAVAILABLE",
                )
            empty = run(
                provider.query_events(
                    {**q, "filter": {"sources": ["unrelated"]}}, **actor
                )
            )
            assert empty["events"] == []
            assert empty["historyCoverage"] == "unknown"
        open_page = run(provider.query_events({"filter": for_query["filter"]}, **actor))
        assert [item["eventId"] for item in open_page["events"]] == ["2"]
        assert open_page["historyCoverage"] == "availableOnly"
    finally:
        run(provider.stop())
