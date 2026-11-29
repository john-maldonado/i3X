"""PostgreSQL provider lifecycle foundation.

Event operations intentionally remain unadvertised until their phase-specific
implementations and conformance tests are complete.
"""

import asyncio
import os
from pathlib import Path
from typing import Any, Mapping, Optional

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
from ..models import PublishEventModel, event_request_dict
from .catalog_store import reconcile_catalog


class PostgresEventProvider(I3XEventProvider):
    provider_name = "postgres"

    def __init__(self, config: Mapping[str, Any]):
        self._dsn_env = str(config.get("dsn_env", "I3X_EVENTS_DATABASE_URL"))
        self._min_pool_size = int(config.get("min_pool_size", 1))
        self._max_pool_size = int(config.get("max_pool_size", 4))
        self._open_timeout = float(config.get("open_timeout_seconds", 10))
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

        self._pool: Optional[ConnectionPool] = None
        self._stream_id: Optional[str] = None

    @property
    def capabilities(self) -> EventProviderCapabilities:
        # Catalog, declaration, publication and retrieval are implemented in Phase 2.
        # The mandatory baseline also requires history and subscriptions, so the
        # extension remains absent from /info until those later phases are complete.
        return EventProviderCapabilities(
            baseline=False,
            declarations=True,
            publish=True,
        )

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
                    cursor.execute(
                        "SELECT stream_id::text FROM i3x_events.stream_head WHERE singleton = true"
                    )
                    stream = cursor.fetchone()
                    if stream is None:
                        raise EventProviderConfigurationError(
                            "Industrial event stream_head singleton is missing"
                        )
                if catalog is not None:
                    reconcile_catalog(connection, catalog)
            self._pool = pool
            self._stream_id = stream[0]
        except Exception:
            pool.close()
            raise

    async def stop(self) -> None:
        await asyncio.to_thread(self._stop_sync)

    def _stop_sync(self) -> None:
        pool, self._pool = self._pool, None
        self._stream_id = None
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

    async def list_event_types(
        self,
        *,
        namespace_uri: Optional[str] = None,
        element_id: Optional[str] = None,
        version: Optional[str] = None,
        principal_id: str,
        scope_id: str,
    ) -> list[Mapping[str, Any]]:
        del principal_id, scope_id
        return await asyncio.to_thread(
            self._list_event_types_sync,
            namespace_uri,
            element_id,
            version,
        )

    def _list_event_types_sync(
        self,
        namespace_uri: Optional[str],
        element_id: Optional[str],
        version: Optional[str],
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
        result = []
        for row in rows:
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
        scope_id: str,
    ) -> list[Mapping[str, Any]]:
        del principal_id, scope_id
        return await asyncio.to_thread(self._list_event_declarations_sync, dict(filters))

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
            clauses.append("d.references_json @> %s")
            parameters.append(Jsonb([{"targetElementId": filters["relatedElementId"]}]))
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT d.element_id, d.display_name, d.event_type_id, d.status, "
            "d.references_json, d.template_for_type_element_id, d.inherited_from, "
            "d.instance_element_id FROM i3x_events.declaration d"
            + where
            + " ORDER BY d.element_id"
        )
        with self._require_pool().connection() as connection:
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
        self, event: Mapping[str, Any], *, principal_id: str, scope_id: str
    ) -> Mapping[str, Any]:
        return await asyncio.to_thread(
            self._publish_event_sync,
            dict(event),
            principal_id,
            scope_id,
        )

    def _publish_event_sync(
        self, event: dict[str, Any], principal_id: str, scope_id: str
    ) -> Mapping[str, Any]:
        # Authorization adapters will use these stable identities before the
        # baseline extension is advertised. Keep them explicit at the boundary.
        del principal_id, scope_id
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

        with pool.connection() as connection:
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
                        if receipt[1] == event:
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
        self, event_id: str, *, principal_id: str, scope_id: str
    ) -> Optional[Mapping[str, Any]]:
        return await asyncio.to_thread(
            self._get_event_sync, event_id, principal_id, scope_id
        )

    def _get_event_sync(
        self, event_id: str, principal_id: str, scope_id: str
    ) -> Optional[Mapping[str, Any]]:
        del principal_id, scope_id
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
            "references": row[7],
            "payload": row[10],
        }
        optional = (
            ("declarationId", row[6]),
            ("correlationId", row[8]),
            ("causationId", row[9]),
        )
        result.update({name: value for name, value in optional if value is not None})
        return result
