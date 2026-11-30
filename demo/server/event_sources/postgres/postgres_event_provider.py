"""PostgreSQL provider lifecycle foundation.

Event operations intentionally remain unadvertised until their phase-specific
implementations and conformance tests are complete.
"""

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import secrets
from typing import Any, AsyncIterator, Mapping, Optional

from jsonschema import Draft202012Validator
from pydantic import ValidationError
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from ..catalog import load_event_catalog
from ..event_interface import (
    EventProviderCapabilities,
    EventProviderConfigurationError,
    EventProviderError,
    I3XEventProvider,
)
from ..filtering import canonicalize_filter, fingerprint, json_equal, matches_filter
from ..models import (
    EventAcknowledgeModel,
    EventRegisterModel,
    EventQueryModel,
    EventSubscriptionCreateModel,
    EventSubscriptionKeyModel,
    EventSyncModel,
    EventUnregisterModel,
    PublishEventModel,
    event_query_dict,
    event_request_dict,
    event_wire_dict,
)
from .history_gaps import check_bounded_history
from .catalog_store import reconcile_catalog
from .hierarchy import DeclarationHierarchy
from .subscription_store import PostgresSubscriptionStore
from ..security import Scope, permissions, scope_key


class PostgresEventProvider(I3XEventProvider):
    provider_name = "postgres"
    supports_event_policy = True

    def __init__(self, config: Mapping[str, Any]):
        self._dsn_env = str(config.get("dsn_env", "I3X_EVENTS_DATABASE_URL"))
        self._min_pool_size = int(config.get("min_pool_size", 1))
        self._max_pool_size = int(config.get("max_pool_size", 4))
        self._open_timeout = float(config.get("open_timeout_seconds", 10))
        self._snapshot_ttl_seconds = int(config.get("snapshot_ttl_seconds", 300))
        self._subscription_scan_limit = int(config.get("subscription_scan_limit", 1000))
        self._stream_poll_seconds = float(config.get("stream_poll_seconds", 0.25))
        configured_catalog = config.get("catalog_path")
        self._catalog_path = None
        if configured_catalog:
            path = Path(str(configured_catalog))
            if not path.is_absolute():
                path = Path(__file__).resolve().parents[2] / path
            self._catalog_path = path
        if not self._dsn_env:
            raise ValueError("PostgreSQL event provider dsn_env must not be empty")
        if self._min_pool_size < 0 or self._max_pool_size < 1:
            raise ValueError("PostgreSQL event provider pool sizes must be non-negative")
        if self._min_pool_size > self._max_pool_size:
            raise ValueError("min_pool_size must not exceed max_pool_size")
        if self._open_timeout <= 0:
            raise ValueError("open_timeout_seconds must be positive")
        if self._snapshot_ttl_seconds <= 0:
            raise ValueError("snapshot_ttl_seconds must be positive")
        if self._subscription_scan_limit <= 0:
            raise ValueError("subscription_scan_limit must be positive")
        if self._stream_poll_seconds <= 0:
            raise ValueError("stream_poll_seconds must be positive")

        self._pool: Optional[ConnectionPool] = None
        self._object_model = None
        self._hierarchy = None
        self._stream_id: Optional[str] = None
        self._subscriptions: Optional[PostgresSubscriptionStore] = None

    @property
    def capabilities(self) -> EventProviderCapabilities:
        return EventProviderCapabilities(
            baseline=True,
            declarations=True,
            publish=True,
            payload_filter=True,
            replay=True,
            resume=True,
            stream=True,
        )

    def bind_object_model(self, instance_source, type_source) -> None:
        self._object_model = instance_source, type_source

    async def start(self) -> None:
        await asyncio.to_thread(self._start_sync)

    def _start_sync(self) -> None:
        if self._pool is not None:
            return

        dsn = os.environ.get(self._dsn_env)
        if not dsn:
            raise EventProviderConfigurationError(
                f"Event provider database URL is not set in environment variable {self._dsn_env}"
            )

        catalog = load_event_catalog(self._catalog_path) if self._catalog_path else None
        pool = ConnectionPool(
            conninfo=dsn,
            min_size=self._min_pool_size,
            max_size=self._max_pool_size,
            open=False,
            kwargs={"autocommit": True},
        )
        try:
            pool.open(wait=True, timeout=self._open_timeout)
            with pool.connection() as connection:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT to_regclass('i3x_events.stream_head')::text")
                    relation = cursor.fetchone()
                    if relation is None or relation[0] is None:
                        raise EventProviderConfigurationError(
                            "Industrial event database migration 001_initial.sql has not been applied"
                        )
                    cursor.execute("SELECT to_regclass('i3x_events.legacy_revision_map')")
                    if cursor.fetchone()[0] is None:
                        raise EventProviderConfigurationError(
                            "Apply migration 005_integer_revisions.sql before enabling events"
                        )
                    cursor.execute("SELECT to_regclass('i3x_events.cursor_token')::text")
                    token_relation = cursor.fetchone()
                    if token_relation is None or token_relation[0] is None:
                        raise EventProviderConfigurationError(
                            "Industrial event database migration 002_query_tokens.sql has not been applied"
                        )
                    cursor.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = 'i3x_events' AND table_name = 'registration' "
                        "AND column_name = 'acknowledged_cursor'"
                    )
                    if cursor.fetchone() is None:
                        raise EventProviderConfigurationError(
                            "Industrial event database migration 003_subscriptions.sql has not been applied"
                        )
                    cursor.execute(
                        "SELECT to_regclass('i3x_events.declaration_references_gin')::text, "
                        "to_regclass('i3x_events.declaration_instance_element')::text"
                    )
                    declaration_indexes = cursor.fetchone()
                    if declaration_indexes is None or any(
                        relation is None for relation in declaration_indexes
                    ):
                        raise EventProviderConfigurationError(
                            "Industrial event database migration "
                            "004_declaration_discovery.sql has not been applied"
                        )
                    cursor.execute("SELECT to_regprocedure('i3x_events.remember_trimmed_context()')")
                    if cursor.fetchone()[0] is None:
                        raise EventProviderConfigurationError(
                            "Apply migration 007_history_gap_evidence.sql before enabling events"
                        )
                    cursor.execute(
                        "SELECT stream_id::text FROM i3x_events.stream_head WHERE singleton = true"
                    )
                    stream = cursor.fetchone()
                    if stream is None:
                        raise EventProviderConfigurationError(
                            "Industrial event stream_head singleton is missing"
                        )
                if catalog is not None:
                    if self._object_model is None:
                        reconcile_catalog(connection, catalog)
                    else:
                        self._hierarchy = DeclarationHierarchy(catalog, *self._object_model)
                        self._hierarchy.refresh(connection)
            self._pool = pool
            self._stream_id = stream[0]
            self._subscriptions = PostgresSubscriptionStore(
                pool, stream[0], self._subscription_scan_limit
            )
        except Exception:
            pool.close()
            raise

    async def stop(self) -> None:
        await asyncio.to_thread(self._stop_sync)

    def _stop_sync(self) -> None:
        pool, self._pool = self._pool, None
        self._stream_id = None
        self._hierarchy = None
        self._subscriptions = None
        if pool is not None:
            pool.close()

    async def health(self) -> Mapping[str, Any]:
        return await asyncio.to_thread(self._health_sync)

    def _health_sync(self) -> Mapping[str, Any]:
        if self._pool is None:
            return {"provider": self.provider_name, "ready": False}
        with self._pool.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                row = cursor.fetchone()
        return {
            "provider": self.provider_name,
            "ready": row == (1,),
            "streamId": self._stream_id,
        }

    def _require_pool(self) -> ConnectionPool:
        if self._pool is None:
            raise EventProviderError(
                503,
                "TEMPORARILY_UNAVAILABLE",
                "Industrial event provider is not ready",
            )
        return self._pool

    def _require_subscriptions(self) -> PostgresSubscriptionStore:
        if self._subscriptions is None:
            raise EventProviderError(
                503,
                "TEMPORARILY_UNAVAILABLE",
                "Industrial event provider is not ready",
            )
        return self._subscriptions

    @staticmethod
    def _validate_subscription_request(model_type, request: Mapping[str, Any]):
        try:
            return model_type.model_validate(request)
        except ValidationError as error:
            first = error.errors()[0] if error.errors() else {}
            location = first.get("loc", ())
            is_filter_error = "filter" in location
            raise EventProviderError(
                422 if is_filter_error else 400,
                "INVALID_FILTER" if is_filter_error else "INVALID_REQUEST",
                first.get("msg", "Invalid event subscription request"),
            ) from error

    async def list_event_types(
        self,
        *,
        namespace_uri: Optional[str] = None,
        element_id: Optional[str] = None,
        version: Optional[int] = None,
        principal_id: str,
        scope_id: Scope,
    ) -> list[Mapping[str, Any]]:
        policy = permissions(scope_id)
        return await asyncio.to_thread(
            self._list_event_types_sync, namespace_uri, element_id, version, policy.event_types
        )

    def _list_event_types_sync(
        self,
        namespace_uri: Optional[str],
        element_id: Optional[str],
        version: Optional[int],
        visible_types: Optional[frozenset[str]],
    ) -> list[Mapping[str, Any]]:
        clauses = []
        parameters = []
        if namespace_uri is not None:
            clauses.append("t.namespace_uri = %s")
            parameters.append(namespace_uri)
        if element_id is not None:
            clauses.append("t.element_id = %s")
            parameters.append(element_id)
        if version is not None:
            clauses.append("v.version = %s")
            parameters.append(version)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT t.element_id, t.namespace_uri, t.source_type_id, v.display_name, "
            "v.version, v.base_element_id, v.base_version, v.abstract, v.effective_schema "
            "FROM i3x_events.event_type t JOIN i3x_events.event_type_version v "
            "ON v.element_id = t.element_id"
            + where
            + " ORDER BY t.element_id, v.version"
        )
        with self._require_pool().connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                rows = cursor.fetchall()
                ancestry = self._load_ancestry(cursor) if visible_types is not None else {}
        result = []
        for row in rows:
            if visible_types is not None and (
                row[0] not in visible_types or not ancestry[(row[0], row[4])].issubset(visible_types)
            ):
                continue
            item = {
                "elementId": row[0],
                "namespaceUri": row[1],
                "sourceTypeId": row[2],
                "displayName": row[3],
                "version": row[4],
                "abstract": row[7],
                "schema": row[8],
            }
            if row[5] is not None:
                item["baseType"] = {"elementId": row[5], "version": row[6]}
            result.append(item)
        return result

    async def list_event_declarations(
        self,
        *,
        filters: Mapping[str, Any],
        principal_id: str,
        scope_id: Scope,
    ) -> list[Mapping[str, Any]]:
        policy = permissions(scope_id)
        for key, identifiers in (("relatedElementId", policy.objects), ("templateForTypeElementId", policy.object_types)):
            if filters.get(key) is not None and not policy.allows(identifiers, filters[key]):
                return []
        values = await asyncio.to_thread(self._list_event_declarations_sync, dict(filters))
        return [visible for item in values if (visible := policy.declaration(item)) is not None]

    def _list_event_declarations_sync(
        self, filters: Mapping[str, Any]
    ) -> list[Mapping[str, Any]]:
        field_map = {
            "templateForTypeElementId": "d.template_for_type_element_id",
            "eventTypeId": "d.event_type_id",
            "declarationId": "d.element_id",
            "status": "d.status",
        }
        clauses = []
        parameters = []
        for name, column in field_map.items():
            if filters.get(name) is not None:
                clauses.append(f"{column} = %s")
                parameters.append(filters[name])
        if filters.get("relatedElementId") is not None:
            related_element_id = filters["relatedElementId"]
            # Effective inherited declarations are mounted at their instance.
            # Explicit associations remain independently discoverable, including
            # multiple contexts for the same stable declaration identity. Match
            # only the extension's DeclaredAt relationship; other contextual
            # references to the same object are not hierarchy mounts.
            clauses.append(
                "d.template_for_type_element_id IS NULL AND d.references_json @> %s"
            )
            parameters.extend(
                [
                    Jsonb(
                        [
                            {
                                "relationshipTypeElementId": "DeclaredAt",
                                "targetElementId": related_element_id,
                            }
                        ]
                    ),
                ]
            )
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT d.element_id, d.display_name, d.event_type_id, d.status, "
            "d.references_json, d.template_for_type_element_id, d.inherited_from, "
            "d.instance_element_id FROM i3x_events.declaration d"
            + where
            + " ORDER BY d.element_id"
        )
        with self._require_pool().connection() as connection:
            if self._hierarchy:
                self._hierarchy.refresh(connection, filters.get("relatedElementId"), filters.get("declarationId"))
            with connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                rows = cursor.fetchall()
                result = []
                for row in rows:
                    cursor.execute(
                        "SELECT version FROM i3x_events.declaration_version "
                        "WHERE declaration_id = %s ORDER BY version",
                        (row[0],),
                    )
                    item = {
                        "elementId": row[0],
                        "displayName": row[1],
                        "eventTypeId": row[2],
                        "supportedVersions": [value[0] for value in cursor.fetchall()],
                        "status": row[3],
                        "references": row[4],
                    }
                    optional = (
                        ("templateForTypeElementId", row[5]),
                        ("inheritedFrom", row[6]),
                        ("instanceElementId", row[7]),
                    )
                    item.update({name: value for name, value in optional if value is not None})
                    result.append(item)
        return result

    async def publish_event(
        self, event: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        return await asyncio.to_thread(
            self._publish_event_sync,
            dict(event),
            principal_id,
            scope_id,
        )

    def _publish_event_sync(
        self, event: dict[str, Any], principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        policy = permissions(scope_id)
        try:
            event = event_request_dict(PublishEventModel.model_validate(event))
        except ValidationError as error:
            first = error.errors()[0] if error.errors() else {}
            raise EventProviderError(
                400,
                "INVALID_REQUEST",
                first.get("msg", "Invalid publication request"),
            ) from error
        pool = self._require_pool()
        event_id = event["eventId"]
        event_type = event["eventType"]
        references = event.get("references", [])
        declaration_id = event.get("declarationId")
        if not policy.allows_event(event) or len(policy.references(references)) != len(references):
            raise EventProviderError(403, "FORBIDDEN", "Publication is unavailable for this event")

        with pool.connection() as connection:
            if declaration_id and self._hierarchy:
                self._hierarchy.refresh(connection, declaration_id=declaration_id)
            with connection.transaction():
                with connection.cursor() as cursor:
                    cursor.execute("SET LOCAL synchronous_commit = on")
                    cursor.execute(
                        "SELECT last_position, GREATEST(clock_timestamp(), last_recorded_at) "
                        "FROM i3x_events.stream_head WHERE singleton = true FOR UPDATE"
                    )
                    head = cursor.fetchone()
                    if head is None:
                        raise EventProviderError(
                            503,
                            "TEMPORARILY_UNAVAILABLE",
                            "Industrial event stream head is unavailable",
                        )

                    cursor.execute(
                        "SELECT recorded_at, original_request FROM i3x_events.publication_receipt "
                        "WHERE event_id = %s",
                        (event_id,),
                    )
                    receipt = cursor.fetchone()
                    if receipt is not None:
                        if not policy.allows_event(receipt[1]):
                            raise EventProviderError(403, "FORBIDDEN", "Publication is unavailable for this event")
                        if json_equal(receipt[1], event):
                            return {
                                "eventId": event_id,
                                "recordedAt": receipt[0],
                                "duplicate": True,
                            }
                        raise EventProviderError(
                            409,
                            "EVENT_ID_CONFLICT",
                            "eventId was already accepted with different content",
                        )

                    cursor.execute(
                        "SELECT abstract, effective_schema FROM i3x_events.event_type_version "
                        "WHERE element_id = %s AND version = %s",
                        (event_type["elementId"], event_type["version"]),
                    )
                    type_version = cursor.fetchone()
                    if type_version is None:
                        raise EventProviderError(
                            422,
                            "INVALID_EVENT_TYPE",
                            "Unknown event type or version",
                        )
                    if type_version[0]:
                        raise EventProviderError(
                            422,
                            "INVALID_EVENT_TYPE",
                            "Abstract event types cannot be published",
                        )
                    errors = list(
                        Draft202012Validator(type_version[1]).iter_errors(event["payload"])
                    )
                    if errors:
                        first = sorted(errors, key=lambda error: list(error.path))[0]
                        location = "/" + "/".join(str(part) for part in first.path)
                        raise EventProviderError(
                            422,
                            "INVALID_SCHEMA",
                            f"Payload does not conform at {location}: {first.message}",
                        )

                    declaration_references = []
                    if declaration_id is not None:
                        cursor.execute(
                            "SELECT d.event_type_id, d.status, d.references_json, "
                            "EXISTS (SELECT 1 FROM i3x_events.declaration_version dv "
                            "WHERE dv.declaration_id = d.element_id AND dv.version = %s) "
                            "FROM i3x_events.declaration d WHERE d.element_id = %s",
                            (event_type["version"], declaration_id),
                        )
                        declaration = cursor.fetchone()
                        if (
                            declaration is None
                            or declaration[0] != event_type["elementId"]
                            or declaration[1] != "active"
                            or not declaration[3]
                        ):
                            raise EventProviderError(
                                422,
                                "INVALID_DECLARATION",
                                "Declaration is unknown, retired, mismatched, or does not support the version",
                            )
                        declaration_references = declaration[2]

                    position = head[0] + 1
                    recorded_at = head[1]
                    related_ids = sorted(
                        {
                            reference["targetElementId"]
                            for reference in [*references, *declaration_references]
                        }
                    )
                    cursor.execute(
                        "INSERT INTO i3x_events.publication_receipt "
                        "(event_id, position, recorded_at, original_request) "
                        "VALUES (%s, %s, %s, %s)",
                        (event_id, position, recorded_at, Jsonb(event)),
                    )
                    cursor.execute(
                        "INSERT INTO i3x_events.event_log "
                        "(position, event_id, event_type_id, event_version, occurred_at, "
                        "recorded_at, source, declaration_id, correlation_id, causation_id, "
                        "payload, references_json, related_element_ids) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            position,
                            event_id,
                            event_type["elementId"],
                            event_type["version"],
                            event["occurredAt"],
                            recorded_at,
                            event["source"],
                            declaration_id,
                            event.get("correlationId"),
                            event.get("causationId"),
                            Jsonb(event["payload"]),
                            Jsonb(references),
                            related_ids,
                        ),
                    )
                    cursor.execute(
                        "UPDATE i3x_events.stream_head SET last_position = %s, "
                        "last_recorded_at = %s WHERE singleton = true",
                        (position, recorded_at),
                    )
                    cursor.execute("SELECT pg_notify('i3x_events_wakeup', '')")
            return {
                "eventId": event_id,
                "recordedAt": recorded_at,
                "duplicate": False,
            }

    async def get_event(
        self, event_id: str, *, principal_id: str, scope_id: Scope
    ) -> Optional[Mapping[str, Any]]:
        return await asyncio.to_thread(
            self._get_event_sync, event_id, principal_id, scope_id
        )

    def _get_event_sync(
        self, event_id: str, principal_id: str, scope_id: Scope
    ) -> Optional[Mapping[str, Any]]:
        policy = permissions(scope_id)
        with self._require_pool().connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT event_id, event_type_id, event_version, occurred_at, recorded_at, "
                    "source, declaration_id, references_json, correlation_id, causation_id, payload "
                    "FROM i3x_events.event_log WHERE event_id = %s",
                    (event_id,),
                )
                row = cursor.fetchone()
        if row is None:
            return None
        result = {
            "eventId": row[0],
            "eventType": {"elementId": row[1], "version": row[2]},
            "occurredAt": row[3],
            "recordedAt": row[4],
            "source": row[5],
            "references": policy.references(row[7]),
            "payload": row[10],
        }
        optional = (
            ("declarationId", row[6]),
            ("correlationId", row[8]),
            ("causationId", row[9]),
        )
        result.update({name: value for name, value in optional if value is not None})
        return result if policy.allows_event(result) else None

    async def query_events(
        self, query: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        return await asyncio.to_thread(
            self._query_events_sync,
            dict(query),
            principal_id,
            scope_id,
        )

    @staticmethod
    def _canonical_instant(value: Optional[datetime]) -> Optional[str]:
        if value is None:
            return None
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _parse_instant(value: str) -> datetime:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    @staticmethod
    def _store_cursor_token(
        cursor,
        *,
        purpose: str,
        stream_id: str,
        scope_fingerprint: str,
        filter_fingerprint: str,
        query_fingerprint: str,
        claims: Mapping[str, Any],
        expires_at: datetime,
    ) -> str:
        token = secrets.token_urlsafe(32)
        cursor.execute(
            "INSERT INTO i3x_events.cursor_token "
            "(token, purpose, stream_id, scope_fingerprint, filter_fingerprint, "
            "query_fingerprint, claims_json, expires_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                token,
                purpose,
                stream_id,
                scope_fingerprint,
                filter_fingerprint,
                query_fingerprint,
                Jsonb(dict(claims)),
                expires_at,
            ),
        )
        return token

    @staticmethod
    def _load_ancestry(cursor) -> dict[tuple[str, int], set[str]]:
        cursor.execute(
            "SELECT element_id, version, base_element_id, base_version "
            "FROM i3x_events.event_type_version"
        )
        parents = {
            (row[0], row[1]): (row[2], row[3]) if row[2] is not None else None
            for row in cursor.fetchall()
        }
        result: dict[tuple[str, int], set[str]] = {}

        def ancestors(key: tuple[str, int], trail: set[tuple[str, int]]) -> set[str]:
            if key in result:
                return result[key]
            if key in trail:
                raise EventProviderError(
                    500,
                    "INTERNAL_ERROR",
                    "Stored event type inheritance contains a cycle",
                )
            parent = parents.get(key)
            if parent is None:
                result[key] = set()
                return result[key]
            value = {parent[0], *ancestors(parent, trail | {key})}
            result[key] = value
            return value

        for key in parents:
            ancestors(key, set())
        return result

    def _query_events_sync(
        self, query: dict[str, Any], principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        try:
            model = EventQueryModel.model_validate(query)
        except ValidationError as error:
            first = error.errors()[0] if error.errors() else {}
            location = first.get("loc", ())
            is_filter_error = bool(location and location[0] == "filter")
            raise EventProviderError(
                422 if is_filter_error else 400,
                "INVALID_FILTER" if is_filter_error else "INVALID_REQUEST",
                first.get("msg", "Invalid historical query"),
            ) from error

        raw_query = event_query_dict(model)
        canonical_filter = canonicalize_filter(raw_query.get("filter", {}))
        filter_fingerprint = fingerprint(canonical_filter)
        query_identity = {
            "filter": canonical_filter,
            "timeBasis": model.timeBasis,
            "startTime": self._canonical_instant(model.startTime),
            "endTime": self._canonical_instant(model.endTime),
        }
        query_fingerprint = fingerprint(query_identity)
        scope_fingerprint = fingerprint(
            ["event-scope", self._stream_id, principal_id, scope_key(scope_id)]
        )
        policy = permissions(scope_id)
        now = datetime.now(timezone.utc)

        with self._require_pool().connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    # Retention and the log read must observe the same commit.
                    cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    last_timestamp = None
                    last_event_id = None
                    if model.pageCursor is not None:
                        cursor.execute(
                            "SELECT purpose, stream_id::text, scope_fingerprint, "
                            "filter_fingerprint, query_fingerprint, claims_json, expires_at "
                            "FROM i3x_events.cursor_token WHERE token = %s",
                            (model.pageCursor,),
                        )
                        token = cursor.fetchone()
                        if token is None:
                            raise EventProviderError(
                                422,
                                "INVALID_CURSOR",
                                "Historical page cursor is invalid",
                            )
                        if token[0] != "page":
                            raise EventProviderError(
                                422,
                                "INVALID_CURSOR",
                                "Cursor purpose is not historical pagination",
                            )
                        if token[6] is not None and token[6] <= now:
                            raise EventProviderError(
                                410,
                                "SNAPSHOT_EXPIRED",
                                "Historical snapshot has expired",
                            )
                        if token[1] != self._stream_id or token[2] != scope_fingerprint:
                            raise EventProviderError(
                                409,
                                "CURSOR_SCOPE_MISMATCH",
                                "Historical cursor belongs to a different authorized stream",
                            )
                        if (
                            token[3] != filter_fingerprint
                            or token[4] != query_fingerprint
                        ):
                            raise EventProviderError(
                                409,
                                "QUERY_CURSOR_MISMATCH",
                                "Historical cursor does not match the repeated query",
                            )
                        claims = token[5]
                        high_water = int(claims["highWater"])
                        snapshot_cursor = claims["snapshotCursor"]
                        coverage = claims["historyCoverage"]
                        expires_at = token[6]
                        last_timestamp = self._parse_instant(claims["lastTimestamp"])
                        last_event_id = claims["lastEventId"]
                    else:
                        cursor.execute(
                            "SELECT stream_id::text, last_position "
                            "FROM i3x_events.stream_head WHERE singleton = true"
                        )
                        head = cursor.fetchone()
                        if head is None:
                            raise EventProviderError(
                                503,
                                "TEMPORARILY_UNAVAILABLE",
                                "Industrial event stream head is unavailable",
                            )
                        if head[0] != self._stream_id:
                            raise EventProviderError(
                                503,
                                "TEMPORARILY_UNAVAILABLE",
                                "Industrial event stream identity changed",
                            )
                        high_water = head[1]
                        coverage = (
                            "unknown"
                            if model.startTime is not None and model.endTime is not None
                            else "availableOnly"
                        )
                        expires_at = now + timedelta(seconds=self._snapshot_ttl_seconds)
                        snapshot_cursor = self._store_cursor_token(
                            cursor,
                            purpose="snapshot",
                            stream_id=self._stream_id,
                            scope_fingerprint=scope_fingerprint,
                            filter_fingerprint=filter_fingerprint,
                            query_fingerprint=query_fingerprint,
                            claims={
                                "highWater": high_water,
                                "historyCoverage": coverage,
                            },
                            expires_at=expires_at,
                        )

                    ancestry = self._load_ancestry(cursor)
                    check_bounded_history(cursor, model, high_water, canonical_filter, ancestry, policy)
                    time_column = (
                        "e.recorded_at"
                        if model.timeBasis == "recordedAt"
                        else "e.occurred_at"
                    )
                    clauses = ["e.position <= %s"]
                    parameters: list[Any] = [high_water]
                    if model.startTime is not None:
                        clauses.append(f"{time_column} >= %s")
                        parameters.append(model.startTime)
                    if model.endTime is not None:
                        clauses.append(f"{time_column} < %s")
                        parameters.append(model.endTime)
                    if last_timestamp is not None:
                        clauses.append(
                            f"({time_column}, e.event_id COLLATE \"C\") > "
                            "(%s, %s COLLATE \"C\")"
                        )
                        parameters.extend([last_timestamp, last_event_id])
                    sql = (
                        "SELECT e.position, e.event_id, e.event_type_id, e.event_version, "
                        "e.occurred_at, e.recorded_at, e.source, e.declaration_id, "
                        "e.references_json, e.correlation_id, e.causation_id, e.payload, "
                        "e.related_element_ids, t.namespace_uri "
                        "FROM i3x_events.event_log e JOIN i3x_events.event_type t "
                        "ON t.element_id = e.event_type_id WHERE "
                        + " AND ".join(clauses)
                        + f" ORDER BY {time_column}, e.event_id COLLATE \"C\""
                    )
                    cursor.execute(sql, parameters)
                    rows = cursor.fetchall()

                    matched_events = []
                    sort_keys = []
                    for row in rows:
                        event_for_filter = {
                            "namespaceUri": row[13],
                            "eventType": {
                                "elementId": row[2],
                                "version": row[3],
                            },
                            "declarationId": row[7],
                            "relatedElementIds": row[12],
                            "source": row[6],
                            "correlationId": row[9],
                            "causationId": row[10],
                            "payload": row[11],
                        }
                        if not policy.matching(
                            event_for_filter,
                            canonical_filter,
                            ancestry.get((row[2], row[3]), set()),
                        ):
                            continue
                        public_event = {
                            "eventId": row[1],
                            "eventType": event_for_filter["eventType"],
                            "occurredAt": row[4],
                            "recordedAt": row[5],
                            "source": row[6],
                            "references": policy.references(row[8]),
                            "payload": row[11],
                        }
                        for name, value in (
                            ("declarationId", row[7]),
                            ("correlationId", row[9]),
                            ("causationId", row[10]),
                        ):
                            if value is not None:
                                public_event[name] = value
                        matched_events.append(public_event)
                        sort_keys.append(
                            (row[5] if model.timeBasis == "recordedAt" else row[4], row[1])
                        )
                        if len(matched_events) > model.limit:
                            break

                    has_more = len(matched_events) > model.limit
                    events = matched_events[: model.limit]
                    next_page_cursor = None
                    if has_more:
                        last_key = sort_keys[model.limit - 1]
                        next_page_cursor = self._store_cursor_token(
                            cursor,
                            purpose="page",
                            stream_id=self._stream_id,
                            scope_fingerprint=scope_fingerprint,
                            filter_fingerprint=filter_fingerprint,
                            query_fingerprint=query_fingerprint,
                            claims={
                                "highWater": high_water,
                                "snapshotCursor": snapshot_cursor,
                                "historyCoverage": coverage,
                                "lastTimestamp": self._canonical_instant(last_key[0]),
                                "lastEventId": last_key[1],
                            },
                            expires_at=expires_at,
                        )

        result = {
            "events": events,
            "snapshotCursor": snapshot_cursor,
            "historyCoverage": coverage,
        }
        if next_page_cursor is not None:
            result["nextPageCursor"] = next_page_cursor
        return result

    async def create_subscription(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        model = self._validate_subscription_request(
            EventSubscriptionCreateModel, request
        )
        return await asyncio.to_thread(
            self._require_subscriptions().create_subscription,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def list_subscriptions(
        self, client_id: str, *, principal_id: str, scope_id: Scope
    ) -> list[Mapping[str, Any]]:
        return await asyncio.to_thread(
            self._require_subscriptions().list_subscriptions,
            client_id,
            principal_id,
            scope_id,
        )

    async def register(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        model = self._validate_subscription_request(EventRegisterModel, request)
        return await asyncio.to_thread(
            self._require_subscriptions().register,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def unregister(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        model = self._validate_subscription_request(EventUnregisterModel, request)
        await asyncio.to_thread(
            self._require_subscriptions().unregister,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def acknowledge(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        model = self._validate_subscription_request(EventAcknowledgeModel, request)
        await asyncio.to_thread(
            self._require_subscriptions().acknowledge,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def sync(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        model = self._validate_subscription_request(EventSyncModel, request)
        return await asyncio.to_thread(
            self._require_subscriptions().sync,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def delete_subscription(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        model = self._validate_subscription_request(EventSubscriptionKeyModel, request)
        await asyncio.to_thread(
            self._require_subscriptions().delete_subscription,
            event_wire_dict(model),
            principal_id,
            scope_id,
        )

    async def stream(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> AsyncIterator[Mapping[str, Any]]:
        model = self._validate_subscription_request(EventSubscriptionKeyModel, request)
        normalized = event_wire_dict(model)
        subscriptions = self._require_subscriptions()
        lease = await asyncio.to_thread(
            subscriptions.acquire_stream_lease, normalized, principal_id
        )

        async def generate():
            transient_positions: dict[str, Mapping[str, Any]] = {}
            checkpoint_tokens: dict[str, str] = {}
            reported_gaps: set[str] = set()
            try:
                while True:
                    batch, progress = await asyncio.to_thread(
                        subscriptions.stream_once,
                        {**normalized, "limit": 100},
                        principal_id,
                        scope_id,
                        transient_positions,
                    )
                    transient_positions.update(progress)
                    emitted = False
                    for registration in batch["registrations"]:
                        registration_id = registration["registrationId"]
                        if "error" in registration:
                            detail = registration["error"]["responseDetail"]
                            if detail["code"] == "HISTORY_UNAVAILABLE":
                                if registration_id not in reported_gaps:
                                    reported_gaps.add(registration_id)
                                    emitted = True
                                    yield {
                                        "event": "retention-gap",
                                        "data": {
                                            "registrationId": registration_id,
                                            "error": registration["error"],
                                        },
                                    }
                                continue
                            raise EventProviderError(
                                detail["status"], detail["code"], detail["detail"]
                            )
                        for delivery in registration["deliveries"]:
                            emitted = True
                            yield {"event": "industrial-event", "data": delivery}
                        checkpoint = registration["checkpointCursor"]
                        if checkpoint_tokens.get(registration_id) != checkpoint:
                            checkpoint_tokens[registration_id] = checkpoint
                            emitted = True
                            yield {
                                "event": "checkpoint",
                                "data": {
                                    "registrationId": registration_id,
                                    "cursor": checkpoint,
                                },
                            }
                    await asyncio.sleep(0 if emitted else self._stream_poll_seconds)
            finally:
                await asyncio.to_thread(
                    subscriptions.release_stream_lease,
                    lease,
                    normalized["subscriptionId"],
                )

        return generate()
