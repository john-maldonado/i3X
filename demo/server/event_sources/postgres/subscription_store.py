"""PostgreSQL reliable subscription state and synchronous delivery."""

from datetime import datetime, timezone
import hashlib
from typing import Any, Mapping, Optional

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from ..event_interface import EventProviderError
from ..filtering import canonicalize_filter, fingerprint
from ..security import EventScope, Scope, permissions, scope_key


class PostgresSubscriptionStore:
    def __init__(self, pool: ConnectionPool, stream_id: str, scan_limit: int = 1000):
        self._pool = pool
        self._stream_id = stream_id
        self._scan_limit = scan_limit

    def _scope_fingerprint(self, principal_id: str, scope_id: Scope) -> str:
        return fingerprint(["event-scope", self._stream_id, principal_id, scope_key(scope_id)])

    @staticmethod
    def _canonical_instant(value: Any) -> str:
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _cursor_digest(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    @staticmethod
    def _not_found() -> EventProviderError:
        return EventProviderError(404, "NOT_FOUND", "Event subscription was not found")

    def _get_subscription(
        self,
        cursor,
        *,
        subscription_id: str,
        client_id: str,
        principal_id: str,
        for_update: bool = False,
    ):
        cursor.execute(
            "SELECT subscription_id::text, client_id, display_name, expires_at, "
            "dispatch_offset FROM i3x_events.subscription "
            "WHERE subscription_id::text = %s AND client_id = %s AND principal_id = %s"
            + (" FOR UPDATE" if for_update else ""),
            (subscription_id, client_id, principal_id),
        )
        row = cursor.fetchone()
        if row is None:
            raise self._not_found()
        if row[3] is not None and row[3] <= datetime.now(timezone.utc):
            raise self._not_found()
        return row

    def _create_consumption_cursor(
        self,
        cursor,
        *,
        scope_fingerprint: str,
        filter_fingerprint: str,
        position: int,
        future_recorded_from: Any = None,
    ) -> str:
        import secrets

        token = secrets.token_urlsafe(32)
        claims: dict[str, Any] = {"position": position}
        if future_recorded_from is not None:
            claims["futureRecordedFrom"] = self._canonical_instant(
                future_recorded_from
            )
        cursor.execute(
            "INSERT INTO i3x_events.cursor_token "
            "(token, purpose, stream_id, scope_fingerprint, filter_fingerprint, "
            "query_fingerprint, claims_json, expires_at) "
            "VALUES (%s, 'consumption', %s, %s, %s, '', %s, NULL)",
            (
                token,
                self._stream_id,
                scope_fingerprint,
                filter_fingerprint,
                Jsonb(claims),
            ),
        )
        return token

    def _load_consumption_cursor(
        self,
        cursor,
        token: str,
        *,
        scope_fingerprint: str,
        filter_fingerprint: str,
    ) -> Mapping[str, Any]:
        cursor.execute(
            "SELECT purpose, stream_id::text, scope_fingerprint, filter_fingerprint, "
            "claims_json, expires_at FROM i3x_events.cursor_token WHERE token = %s",
            (token,),
        )
        row = cursor.fetchone()
        if row is None or row[0] != "consumption":
            raise EventProviderError(
                422, "INVALID_CURSOR", "Cursor is not a consumption cursor"
            )
        if row[5] is not None and row[5] <= datetime.now(timezone.utc):
            raise EventProviderError(410, "CURSOR_EXPIRED", "Consumption cursor expired")
        if row[1] != self._stream_id or row[2] != scope_fingerprint:
            raise EventProviderError(
                409,
                "CURSOR_SCOPE_MISMATCH",
                "Cursor belongs to a different authorized event stream",
            )
        if row[3] != filter_fingerprint:
            raise EventProviderError(
                409,
                "CURSOR_FILTER_MISMATCH",
                "Cursor does not match the registration filter",
            )
        return row[4]

    @staticmethod
    def _normalize_start(spec: Mapping[str, Any]) -> dict[str, Any]:
        start = dict(spec.get("start") or {"mode": "live"})
        start["onHistoryGap"] = start.get("onHistoryGap", "reject")
        if "recordedFrom" in start:
            value = start["recordedFrom"]
            if isinstance(value, str):
                value = datetime.fromisoformat(value.replace("Z", "+00:00"))
            start["recordedFrom"] = (
                value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            )
        return start

    def _registration_response(self, row) -> dict[str, Any]:
        return {
            "registrationId": row[0],
            "filter": row[1],
            "startCursor": row[2],
            "acknowledgedCursor": row[3],
            "historyGapAccepted": row[4],
        }

    def _load_registrations(self, cursor, subscription_id: str):
        cursor.execute(
            "SELECT registration_id, wire_filter, start_cursor, "
            "acknowledged_cursor, history_gap_accepted "
            "FROM i3x_events.registration "
            "WHERE subscription_id::text = %s AND status <> 'retired' "
            "ORDER BY registration_id COLLATE \"C\"",
            (subscription_id,),
        )
        return [self._registration_response(row) for row in cursor.fetchall()]

    def _subscription_response(self, cursor, row) -> dict[str, Any]:
        result = {
            "subscriptionId": row[0],
            "clientId": row[1],
            "registrations": self._load_registrations(cursor, row[0]),
        }
        if row[2] is not None:
            result["displayName"] = row[2]
        if row[3] is not None:
            result["expiresAt"] = row[3]
        return result

    def _history_gap_start(
        self,
        cursor,
        *,
        requested_position: int,
        trimmed_through: int,
        on_history_gap: str,
    ) -> tuple[int, bool]:
        if requested_position >= trimmed_through:
            return requested_position, False
        if on_history_gap != "earliestAvailable":
            raise EventProviderError(
                410,
                "HISTORY_UNAVAILABLE",
                "Requested subscription history is no longer retained",
            )
        return trimmed_through, True

    def _insert_registration(
        self,
        cursor,
        *,
        subscription_id: str,
        spec: Mapping[str, Any],
        principal_id: str,
        scope_id: Scope,
        allow_retry: bool,
    ) -> dict[str, Any]:
        registration_id = spec["registrationId"]
        wire_filter = dict(spec["filter"])
        canonical_filter = canonicalize_filter(wire_filter)
        filter_fingerprint = fingerprint(canonical_filter)
        scope_fingerprint = self._scope_fingerprint(principal_id, scope_id)
        original_start = self._normalize_start(spec)

        cursor.execute(
            "SELECT registration_id, wire_filter, start_cursor, acknowledged_cursor, "
            "history_gap_accepted, canonical_filter, filter_fingerprint, "
            "original_start, status, scope_fingerprint FROM i3x_events.registration "
            "WHERE subscription_id::text = %s AND registration_id = %s FOR UPDATE",
            (subscription_id, registration_id),
        )
        existing = cursor.fetchone()
        if existing is not None:
            if existing[8] == "retired":
                raise EventProviderError(
                    409,
                    "REGISTRATION_RETIRED",
                    "Registration identifiers cannot be reused",
                )
            if existing[9] != scope_fingerprint:
                raise EventProviderError(409, "CURSOR_SCOPE_MISMATCH", "Registration authorization has changed")
            if (
                allow_retry
                and existing[6] == filter_fingerprint
                and existing[7] == original_start
            ):
                return self._registration_response(existing[:5])
            raise EventProviderError(
                409,
                "REGISTRATION_CONFLICT",
                "Registration identifier is already used by a different request",
            )

        cursor.execute(
            "SELECT last_position, trimmed_through FROM i3x_events.stream_head "
            "WHERE singleton = true FOR UPDATE"
        )
        head = cursor.fetchone()
        if head is None:
            raise EventProviderError(
                503, "TEMPORARILY_UNAVAILABLE", "Event stream head is unavailable"
            )
        high_water, trimmed_through = int(head[0]), int(head[1])
        mode = original_start["mode"]
        start_position = high_water
        future_recorded_from = None
        history_gap_accepted = False
        start_cursor = None

        if mode == "replay":
            recorded_from = datetime.fromisoformat(
                original_start["recordedFrom"].replace("Z", "+00:00")
            )
            cursor.execute(
                "SELECT min(recorded_at) FROM i3x_events.event_log"
            )
            earliest_recorded = cursor.fetchone()[0]
            has_gap = trimmed_through > 0 and (
                earliest_recorded is None or recorded_from < earliest_recorded
            )
            if has_gap:
                start_position, history_gap_accepted = self._history_gap_start(
                    cursor,
                    requested_position=trimmed_through - 1,
                    trimmed_through=trimmed_through,
                    on_history_gap=original_start["onHistoryGap"],
                )
            else:
                cursor.execute(
                    "SELECT position FROM i3x_events.event_log "
                    "WHERE recorded_at >= %s ORDER BY position LIMIT 1",
                    (recorded_from,),
                )
                first = cursor.fetchone()
                if first is None:
                    start_position = high_water
                    future_recorded_from = recorded_from
                else:
                    start_position = int(first[0]) - 1
        elif mode == "resume":
            claims = self._load_consumption_cursor(
                cursor,
                original_start["cursor"],
                scope_fingerprint=scope_fingerprint,
                filter_fingerprint=filter_fingerprint,
            )
            requested_position = int(claims["position"])
            start_position, history_gap_accepted = self._history_gap_start(
                cursor,
                requested_position=requested_position,
                trimmed_through=trimmed_through,
                on_history_gap=original_start["onHistoryGap"],
            )
            future_recorded_from = claims.get("futureRecordedFrom")
            if not history_gap_accepted:
                start_cursor = original_start["cursor"]

        if start_cursor is None:
            start_cursor = self._create_consumption_cursor(
                cursor,
                scope_fingerprint=scope_fingerprint,
                filter_fingerprint=filter_fingerprint,
                position=start_position,
                future_recorded_from=future_recorded_from,
            )

        cursor.execute(
            "INSERT INTO i3x_events.registration "
            "(subscription_id, registration_id, canonical_filter, filter_fingerprint, "
            "scope_fingerprint, original_start, start_position, ack_position, "
            "history_gap_accepted, status, wire_filter, start_cursor, "
            "acknowledged_cursor, future_recorded_from) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'active', %s, %s, %s, %s)",
            (
                subscription_id,
                registration_id,
                Jsonb(canonical_filter),
                filter_fingerprint,
                scope_fingerprint,
                Jsonb(original_start),
                start_position,
                start_position,
                history_gap_accepted,
                Jsonb(wire_filter),
                start_cursor,
                start_cursor,
                future_recorded_from,
            ),
        )
        cursor.execute(
            "INSERT INTO i3x_events.issued_position "
            "(subscription_id, registration_id, cursor_digest, position) "
            "VALUES (%s, %s, %s, %s)",
            (
                subscription_id,
                registration_id,
                self._cursor_digest(start_cursor),
                start_position,
            ),
        )
        return {
            "registrationId": registration_id,
            "filter": wire_filter,
            "startCursor": start_cursor,
            "acknowledgedCursor": start_cursor,
            "historyGapAccepted": history_gap_accepted,
        }

    def create_subscription(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        registrations = request.get("registrations", [])
        registration_ids = [item["registrationId"] for item in registrations]
        if len(registration_ids) != len(set(registration_ids)):
            raise EventProviderError(
                400,
                "INVALID_REQUEST",
                "Initial registration identifiers must be unique",
            )
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO i3x_events.subscription "
                        "(principal_id, client_id, display_name) VALUES (%s, %s, %s) "
                        "RETURNING subscription_id::text, client_id, display_name, expires_at",
                        (
                            principal_id,
                            request["clientId"],
                            request.get("displayName"),
                        ),
                    )
                    subscription = cursor.fetchone()
                    created = [
                        self._insert_registration(
                            cursor,
                            subscription_id=subscription[0],
                            spec=spec,
                            principal_id=principal_id,
                            scope_id=scope_id,
                            allow_retry=False,
                        )
                        for spec in registrations
                    ]
        result = {
            "subscriptionId": subscription[0],
            "clientId": subscription[1],
            "registrations": created,
        }
        if subscription[2] is not None:
            result["displayName"] = subscription[2]
        if subscription[3] is not None:
            result["expiresAt"] = subscription[3]
        return result

    def list_subscriptions(
        self, client_id: str, principal_id: str, scope_id: Scope
    ) -> list[Mapping[str, Any]]:
        del scope_id
        with self._pool.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT subscription_id::text, client_id, display_name, expires_at, "
                    "dispatch_offset FROM i3x_events.subscription "
                    "WHERE client_id = %s AND principal_id = %s "
                    "AND (expires_at IS NULL OR expires_at > now()) "
                    "ORDER BY created_at, subscription_id",
                    (client_id, principal_id),
                )
                return [
                    self._subscription_response(cursor, row)
                    for row in cursor.fetchall()
                ]

    def register(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    self._get_subscription(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        client_id=request["clientId"],
                        principal_id=principal_id,
                        for_update=True,
                    )
                    return self._insert_registration(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        spec=request["registration"],
                        principal_id=principal_id,
                        scope_id=scope_id,
                        allow_retry=True,
                    )

    def unregister(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> None:
        del scope_id
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    self._get_subscription(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        client_id=request["clientId"],
                        principal_id=principal_id,
                        for_update=True,
                    )
                    cursor.execute(
                        "UPDATE i3x_events.registration SET status = 'retired', "
                        "retired_at = now() WHERE subscription_id::text = %s "
                        "AND registration_id = %s AND status <> 'retired' RETURNING 1",
                        (request["subscriptionId"], request["registrationId"]),
                    )
                    if cursor.fetchone() is None:
                        raise EventProviderError(
                            404, "NOT_FOUND", "Event registration was not found"
                        )
                    cursor.execute(
                        "DELETE FROM i3x_events.issued_position "
                        "WHERE subscription_id::text = %s AND registration_id = %s",
                        (request["subscriptionId"], request["registrationId"]),
                    )

    def delete_subscription(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> None:
        del scope_id
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    self._get_subscription(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        client_id=request["clientId"],
                        principal_id=principal_id,
                        for_update=True,
                    )
                    cursor.execute(
                        "DELETE FROM i3x_events.subscription "
                        "WHERE subscription_id::text = %s",
                        (request["subscriptionId"],),
                    )

    def _validate_acknowledgments(
        self,
        cursor,
        *,
        subscription_id: str,
        acknowledgments: list[Mapping[str, Any]],
        current_scope_fingerprint: str,
    ) -> list[tuple[str, str, int, Any]]:
        registration_ids = [item["registrationId"] for item in acknowledgments]
        if len(registration_ids) != len(set(registration_ids)):
            raise EventProviderError(
                422,
                "INVALID_ACKNOWLEDGMENT",
                "Only one acknowledgment per registration is allowed",
            )
        validated = []
        for item in sorted(acknowledgments, key=lambda value: value["registrationId"]):
            cursor.execute(
                "SELECT filter_fingerprint, scope_fingerprint, status "
                "FROM i3x_events.registration WHERE subscription_id::text = %s "
                "AND registration_id = %s FOR UPDATE",
                (subscription_id, item["registrationId"]),
            )
            registration = cursor.fetchone()
            if registration is None or registration[2] == "retired":
                raise EventProviderError(
                    422,
                    "INVALID_ACKNOWLEDGMENT",
                    "Acknowledgment registration is not active",
                )
            if registration[1] != current_scope_fingerprint:
                raise EventProviderError(
                    409,
                    "CURSOR_SCOPE_MISMATCH",
                    "Authorization scope changed since registration activation",
                )
            digest = self._cursor_digest(item["cursor"])
            cursor.execute(
                "SELECT position FROM i3x_events.issued_position "
                "WHERE subscription_id::text = %s AND registration_id = %s "
                "AND cursor_digest = %s",
                (subscription_id, item["registrationId"], digest),
            )
            issued = cursor.fetchone()
            if issued is None:
                raise EventProviderError(
                    422,
                    "INVALID_ACKNOWLEDGMENT",
                    "Acknowledgment cursor was not issued for this registration",
                )
            claims = self._load_consumption_cursor(
                cursor,
                item["cursor"],
                scope_fingerprint=registration[1],
                filter_fingerprint=registration[0],
            )
            if int(claims["position"]) != int(issued[0]):
                raise EventProviderError(
                    422,
                    "INVALID_ACKNOWLEDGMENT",
                    "Acknowledgment cursor position is inconsistent",
                )
            validated.append(
                (
                    item["registrationId"],
                    item["cursor"],
                    int(issued[0]),
                    claims.get("futureRecordedFrom"),
                )
            )
        return validated

    @staticmethod
    def _apply_acknowledgments(cursor, subscription_id: str, validated) -> None:
        for registration_id, token, position, future_recorded_from in validated:
            cursor.execute(
                "UPDATE i3x_events.registration SET ack_position = %s, "
                "acknowledged_cursor = %s, future_recorded_from = %s "
                "WHERE subscription_id::text = %s AND registration_id = %s "
                "AND ack_position < %s",
                (
                    position,
                    token,
                    future_recorded_from,
                    subscription_id,
                    registration_id,
                    position,
                ),
            )

    def acknowledge(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> None:
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    self._get_subscription(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        client_id=request["clientId"],
                        principal_id=principal_id,
                        for_update=True,
                    )
                    validated = self._validate_acknowledgments(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        acknowledgments=request["acknowledgments"],
                        current_scope_fingerprint=self._scope_fingerprint(
                            principal_id, scope_id
                        ),
                    )
                    self._apply_acknowledgments(
                        cursor, request["subscriptionId"], validated
                    )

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

        def ancestors(key, trail):
            if key in result:
                return result[key]
            if key in trail:
                raise EventProviderError(
                    500, "INTERNAL_ERROR", "Stored event type inheritance has a cycle"
                )
            parent = parents.get(key)
            result[key] = (
                set()
                if parent is None
                else {parent[0], *ancestors(parent, trail | {key})}
            )
            return result[key]

        for key in parents:
            ancestors(key, set())
        return result

    @staticmethod
    def _public_event(row) -> dict[str, Any]:
        event = {
            "eventId": row[1],
            "eventType": {"elementId": row[2], "version": row[3]},
            "occurredAt": row[4],
            "recordedAt": row[5],
            "source": row[6],
            "references": row[8],
            "payload": row[11],
        }
        for name, value in (
            ("declarationId", row[7]),
            ("correlationId", row[9]),
            ("causationId", row[10]),
        ):
            if value is not None:
                event[name] = value
        return event

    @staticmethod
    def _filter_event(row) -> dict[str, Any]:
        return {
            "namespaceUri": row[13],
            "eventType": {"elementId": row[2], "version": row[3]},
            "declarationId": row[7],
            "relatedElementIds": row[12],
            "source": row[6],
            "correlationId": row[9],
            "causationId": row[10],
            "payload": row[11],
        }

    def _issue_position(
        self,
        cursor,
        *,
        subscription_id: str,
        registration_id: str,
        scope_fingerprint: str,
        filter_fingerprint: str,
        position: int,
        future_recorded_from: Any,
    ) -> str:
        token = self._create_consumption_cursor(
            cursor,
            scope_fingerprint=scope_fingerprint,
            filter_fingerprint=filter_fingerprint,
            position=position,
            future_recorded_from=future_recorded_from,
        )
        cursor.execute(
            "INSERT INTO i3x_events.issued_position "
            "(subscription_id, registration_id, cursor_digest, position) "
            "VALUES (%s, %s, %s, %s)",
            (
                subscription_id,
                registration_id,
                self._cursor_digest(token),
                position,
            ),
        )
        return token

    def _dispatch_registration(
        self,
        cursor,
        *,
        subscription_id: str,
        row,
        high_water: int,
        trimmed_through: int,
        delivery_limit: int,
        ancestry: Mapping[tuple[str, int], set[str]],
        current_scope_fingerprint: str,
        policy: EventScope,
        transient: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        (
            registration_id,
            canonical_filter,
            filter_fingerprint,
            scope_fingerprint,
            ack_position,
            acknowledged_cursor,
            future_recorded_from,
            status,
        ) = row
        if transient is not None and int(transient["position"]) > ack_position:
            ack_position = int(transient["position"])
            acknowledged_cursor = transient["cursor"]
            future_recorded_from = transient.get("futureRecordedFrom")
        if scope_fingerprint != current_scope_fingerprint:
            return {
                "registrationId": registration_id,
                "error": {
                    "success": False,
                    "responseDetail": {
                        "title": "Conflict",
                        "status": 409,
                        "detail": "Authorization scope changed since registration activation",
                        "code": "CURSOR_SCOPE_MISMATCH",
                    },
                },
            }
        if status == "gap" or ack_position < trimmed_through:
            if status != "gap":
                cursor.execute(
                    "UPDATE i3x_events.registration SET status = 'gap' "
                    "WHERE subscription_id::text = %s AND registration_id = %s",
                    (subscription_id, registration_id),
                )
            return {
                "registrationId": registration_id,
                "error": {
                    "success": False,
                    "responseDetail": {
                        "title": "Gone",
                        "status": 410,
                        "detail": "Registration progress is no longer retained",
                        "code": "HISTORY_UNAVAILABLE",
                    },
                },
            }
        if delivery_limit <= 0:
            return {
                "registrationId": registration_id,
                "deliveries": [],
                "checkpointCursor": acknowledged_cursor,
                "_progress": {
                    "position": ack_position,
                    "cursor": acknowledged_cursor,
                    "futureRecordedFrom": future_recorded_from,
                },
            }

        cursor.execute(
            "SELECT e.position, e.event_id, e.event_type_id, e.event_version, "
            "e.occurred_at, e.recorded_at, e.source, e.declaration_id, "
            "e.references_json, e.correlation_id, e.causation_id, e.payload, "
            "e.related_element_ids, t.namespace_uri "
            "FROM i3x_events.event_log e JOIN i3x_events.event_type t "
            "ON t.element_id = e.event_type_id WHERE e.position > %s "
            "AND e.position <= %s ORDER BY e.position LIMIT %s",
            (ack_position, high_water, self._scan_limit),
        )
        rows = cursor.fetchall()
        deliveries = []
        checkpoint_position = ack_position
        checkpoint_future = future_recorded_from
        for event_row in rows:
            if len(deliveries) >= delivery_limit:
                break
            if (
                checkpoint_future is not None
                and event_row[5] < checkpoint_future
            ):
                checkpoint_position = int(event_row[0])
                continue
            if checkpoint_future is not None:
                checkpoint_future = None
            if policy.matching(
                self._filter_event(event_row),
                canonical_filter,
                ancestry.get((event_row[2], event_row[3]), set()),
            ):
                delivery_cursor = self._issue_position(
                    cursor,
                    subscription_id=subscription_id,
                    registration_id=registration_id,
                    scope_fingerprint=scope_fingerprint,
                    filter_fingerprint=filter_fingerprint,
                    position=int(event_row[0]),
                    future_recorded_from=checkpoint_future,
                )
                event = self._public_event(event_row)
                event["references"] = policy.references(event["references"])
                deliveries.append(
                    {
                        "cursor": delivery_cursor,
                        "event": event,
                        "registrationId": registration_id,
                    }
                )
            checkpoint_position = int(event_row[0])

        if checkpoint_position == ack_position:
            checkpoint_cursor = acknowledged_cursor
        else:
            checkpoint_cursor = self._issue_position(
                cursor,
                subscription_id=subscription_id,
                registration_id=registration_id,
                scope_fingerprint=scope_fingerprint,
                filter_fingerprint=filter_fingerprint,
                position=checkpoint_position,
                future_recorded_from=checkpoint_future,
            )
        return {
            "registrationId": registration_id,
            "deliveries": deliveries,
            "checkpointCursor": checkpoint_cursor,
            "_progress": {
                "position": checkpoint_position,
                "cursor": checkpoint_cursor,
                "futureRecordedFrom": checkpoint_future,
            },
        }

    def _dispatch(
        self,
        request: Mapping[str, Any],
        principal_id: str,
        scope_id: Scope,
        *,
        acquire_delivery_lock: bool,
        transient_positions: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> tuple[Mapping[str, Any], dict[str, Mapping[str, Any]]]:
        with self._pool.connection() as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    subscription = self._get_subscription(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        client_id=request["clientId"],
                        principal_id=principal_id,
                        for_update=True,
                    )
                    if acquire_delivery_lock:
                        cursor.execute(
                            "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                            ("i3x-events:" + request["subscriptionId"],),
                        )
                        if not cursor.fetchone()[0]:
                            raise EventProviderError(
                                409,
                                "DELIVERY_CONFLICT",
                                "Another delivery operation is active for this subscription",
                            )
                    validated = self._validate_acknowledgments(
                        cursor,
                        subscription_id=request["subscriptionId"],
                        acknowledgments=request.get("acknowledgments", []),
                        current_scope_fingerprint=self._scope_fingerprint(
                            principal_id, scope_id
                        ),
                    )
                    self._apply_acknowledgments(
                        cursor, request["subscriptionId"], validated
                    )
                    cursor.execute(
                        "SELECT last_position, trimmed_through FROM i3x_events.stream_head "
                        "WHERE singleton = true"
                    )
                    high_water, trimmed_through = cursor.fetchone()
                    cursor.execute(
                        "SELECT registration_id, canonical_filter, filter_fingerprint, "
                        "scope_fingerprint, ack_position, acknowledged_cursor, "
                        "future_recorded_from, status FROM i3x_events.registration "
                        "WHERE subscription_id::text = %s AND status <> 'retired' "
                        "ORDER BY registration_id COLLATE \"C\" FOR UPDATE",
                        (request["subscriptionId"],),
                    )
                    registrations = cursor.fetchall()
                    if not registrations:
                        return {"registrations": []}, {}
                    offset = int(subscription[4]) % len(registrations)
                    registrations = registrations[offset:] + registrations[:offset]
                    cursor.execute(
                        "UPDATE i3x_events.subscription SET dispatch_offset = %s "
                        "WHERE subscription_id::text = %s",
                        ((offset + 1) % len(registrations), request["subscriptionId"]),
                    )
                    ancestry = self._load_ancestry(cursor)
                    remaining = int(request.get("limit", 100))
                    batches = []
                    progress = {}
                    for index, registration in enumerate(registrations):
                        remaining_registrations = len(registrations) - index
                        allocation = (
                            max(1, remaining // remaining_registrations)
                            if remaining > 0
                            else 0
                        )
                        batch = self._dispatch_registration(
                            cursor,
                            subscription_id=request["subscriptionId"],
                            row=registration,
                            high_water=int(high_water),
                            trimmed_through=int(trimmed_through),
                            delivery_limit=allocation,
                            ancestry=ancestry,
                            policy=permissions(scope_id),
                            current_scope_fingerprint=self._scope_fingerprint(
                                principal_id, scope_id
                            ),
                            transient=(transient_positions or {}).get(
                                registration[0]
                            ),
                        )
                        if "_progress" in batch:
                            progress[registration[0]] = batch.pop("_progress")
                        batches.append(batch)
                        remaining -= len(batch.get("deliveries", []))
                    return {"registrations": batches}, progress

    def sync(
        self, request: Mapping[str, Any], principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        result, _ = self._dispatch(
            request,
            principal_id,
            scope_id,
            acquire_delivery_lock=True,
        )
        return result

    def acquire_stream_lease(
        self, request: Mapping[str, Any], principal_id: str
    ):
        connection = self._pool.getconn()
        try:
            with connection.cursor() as cursor:
                self._get_subscription(
                    cursor,
                    subscription_id=request["subscriptionId"],
                    client_id=request["clientId"],
                    principal_id=principal_id,
                )
                cursor.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                    ("i3x-events:" + request["subscriptionId"],),
                )
                if not cursor.fetchone()[0]:
                    raise EventProviderError(
                        409,
                        "DELIVERY_CONFLICT",
                        "Another delivery operation is active for this subscription",
                    )
            return connection
        except Exception:
            self._pool.putconn(connection)
            raise

    def release_stream_lease(self, connection, subscription_id: str) -> None:
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                    ("i3x-events:" + subscription_id,),
                )
        finally:
            self._pool.putconn(connection)

    def stream_once(
        self,
        request: Mapping[str, Any],
        principal_id: str,
        scope_id: Scope,
        transient_positions: Mapping[str, Mapping[str, Any]],
    ) -> tuple[Mapping[str, Any], dict[str, Mapping[str, Any]]]:
        return self._dispatch(
            request,
            principal_id,
            scope_id,
            acquire_delivery_lock=False,
            transient_positions=transient_positions,
        )
