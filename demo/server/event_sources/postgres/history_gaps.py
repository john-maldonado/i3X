"""Detect provably missing records using retained publication receipts."""

from ..event_interface import EventProviderError


def check_bounded_history(
    cursor, model, high_water, canonical_filter, ancestry, policy
):
    if model.startTime is None or model.endTime is None:
        return
    timestamp = (
        "r.recorded_at"
        if model.timeBasis == "recordedAt"
        else "(r.original_request->>'occurredAt')::timestamptz"
    )
    cursor.execute(
        "SELECT r.original_request, r.trimmed_related_ids, t.namespace_uri "
        "FROM i3x_events.publication_receipt r "
        "JOIN i3x_events.event_type t ON t.element_id=r.original_request #>> '{eventType,elementId}' "
        "WHERE r.position <= LEAST(%s, (SELECT trimmed_through FROM i3x_events.stream_head WHERE singleton)) "
        f"AND {timestamp} >= %s AND {timestamp} < %s "
        "AND NOT EXISTS (SELECT 1 FROM i3x_events.event_log e WHERE e.position=r.position)",
        (high_water, model.startTime, model.endTime),
    )
    for event, related, namespace in cursor:
        # For pre-migration losses only explicit references are provable. Never
        # infer historical mounts by consulting today's declaration catalog.
        if related is None:
            related = [r["targetElementId"] for r in event.get("references", [])]
        candidate = {**event, "relatedElementIds": related, "namespaceUri": namespace}
        ref = event["eventType"]
        if policy.matching(
            candidate,
            canonical_filter,
            ancestry.get((ref["elementId"], ref["version"]), set()),
        ):
            raise EventProviderError(
                410,
                "HISTORY_UNAVAILABLE",
                "Matching events in this time range were trimmed",
            )
