"""Deployment-supplied effective permissions for one authenticated principal."""

from dataclasses import dataclass
from typing import Any, Mapping, Optional

from .event_interface import EventProviderError, Scope
from .filtering import fingerprint, matches_filter


@dataclass(frozen=True)
class EventScope:
    """None grants all identifiers in a dimension. An empty set grants none."""

    operations: Optional[frozenset[str]] = None
    event_types: Optional[frozenset[str]] = None
    declarations: Optional[frozenset[str]] = None
    objects: Optional[frozenset[str]] = None
    object_types: Optional[frozenset[str]] = None
    sources: Optional[frozenset[str]] = None
    generation: str = ""

    def __post_init__(self):
        for name in ("operations", "event_types", "declarations", "objects", "object_types", "sources"):
            values = getattr(self, name)
            if values is not None:
                if not isinstance(values, (set, frozenset)) or not all(isinstance(v, str) for v in values):
                    raise ValueError(f"{name} requires a set of identifiers")
                object.__setattr__(self, name, frozenset(values))

    def key(self) -> str:
        return fingerprint(["authenticated-v1", self.generation, *[
            sorted(values) if values is not None else None
            for values in (self.operations, self.event_types, self.declarations,
                           self.objects, self.object_types, self.sources)
        ]])

    @staticmethod
    def allows(identifiers, value) -> bool:
        return identifiers is None or value in identifiers

    def require_operation(self, operation: str) -> None:
        if not self.allows(self.operations, operation):
            raise EventProviderError(403, "FORBIDDEN", "Operation is unavailable to this principal")

    def allows_event(self, event: Mapping[str, Any]) -> bool:
        declaration = event.get("declarationId")
        return (self.allows(self.event_types, event["eventType"]["elementId"])
                and self.allows(self.sources, event["source"])
                and (declaration is None or self.allows(self.declarations, declaration)))

    def references(self, references):
        return [r for r in references if self.allows(self.objects, r["targetElementId"])]

    def declaration(self, item):
        if (not self.allows(self.declarations, item["elementId"])
                or not self.allows(self.event_types, item["eventTypeId"])):
            return None
        result = {**item, "references": self.references(item["references"])}
        for field, allowed in (("instanceElementId", self.objects),
                               ("templateForTypeElementId", self.object_types),
                               ("inheritedFrom", self.declarations)):
            if field in result and not self.allows(allowed, result[field]):
                del result[field]
        return result

    def matching(self, event, canonical_filter, ancestors) -> bool:
        if not self.allows_event(event):
            return False
        if self.objects is not None:
            event = {**event, "relatedElementIds": self.objects.intersection(event.get("relatedElementIds", []))}
        if self.event_types is not None:
            ancestors = self.event_types.intersection(ancestors)
        return matches_filter(event, canonical_filter, ancestors)


@dataclass(frozen=True)
class EventAccess:
    principal_id: str
    scope: EventScope = EventScope()

    def __post_init__(self):
        if not isinstance(self.principal_id, str) or not self.principal_id.strip() or not isinstance(self.scope, EventScope):
            raise ValueError("A stable authenticated principal and EventScope are required")


# Existing trusted development/provider callers supply a string scope identity.
ALL = EventScope()


def permissions(scope: Scope) -> EventScope:
    if isinstance(scope, str):
        return ALL
    if not isinstance(scope, EventScope):
        raise TypeError("Invalid event scope")
    return scope


def scope_key(scope: Scope) -> str:
    return scope if isinstance(scope, str) else scope.key()
