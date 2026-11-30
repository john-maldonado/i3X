"""Project declaration templates onto the existing object model."""

from dataclasses import replace
import json
from threading import Lock
from uuid import NAMESPACE_URL, uuid5

from ..catalog import EventCatalog
from ..event_interface import EventProviderConfigurationError
from .catalog_store import reconcile_catalog


def _parents(object_type):
    related = object_type.get("related") or {}
    if related.get("relationshipType") == "InheritsFrom":
        return tuple(related.get("types", []))
    return ()


def _instance(obj):
    return (obj["typeElementId"], obj["displayName"]) if obj else None


def _instance_id(template_id, object_id):
    # Use the identifiers only. Names, tree paths and schema revisions change.
    key = json.dumps([template_id, object_id], separators=(",", ":"), ensure_ascii=False)
    return "urn:uuid:" + str(uuid5(NAMESPACE_URL, "urn:i3x:effective-declaration:" + key))


class DeclarationHierarchy:
    def __init__(self, catalog, instance_source, type_source):
        self.catalog = catalog
        self.instances = instance_source
        self.types = type_source
        self.templates = {d.element_id: d for d in catalog.declarations if d.template_for_type_element_id}
        self.objects = None
        self.parents = {}
        self.aliases = {}
        self.neighbors = {}
        self.targets = {}
        self.lock = Lock()
        for declaration in catalog.declarations:
            targets = {r["targetElementId"] for r in declaration.references}
            for target in targets:
                self.neighbors.setdefault(target, set()).update(targets)

    def _unchanged(self, object_id):
        # Object-centric discovery normally needs only this object, its type
        # lineage and any co-mounted objects whose edges will be exposed.
        pending = []
        for target in {object_id} | self.neighbors.get(object_id, set()):
            obj = _instance(self.instances.get_instance_by_id(target))
            if obj != self.objects.get(target):
                return False
            if obj:
                pending.append(obj[0])
        seen = set()
        while pending:
            element_id = pending.pop()
            if element_id in seen:
                continue
            seen.add(element_id)
            current = self.types.get_object_type_by_id(element_id)
            if not current or _parents(current) != self.parents.get(element_id):
                return False
            pending.extend(self.aliases[r] for r in self.parents[element_id] if r in self.aliases)
        return True

    def refresh(self, connection, object_id=None, declaration_id=None):
        with self.lock:
            if self.objects is not None and object_id is not None and self._unchanged(object_id):
                return
            if object_id is None and declaration_id in self.targets and all(
                self._unchanged(target) for target in self.targets[declaration_id]
            ):
                return
            objects = {o["elementId"]: _instance(o) for o in self.instances.get_instances()}
            types = self.types.get_object_types()
            parents = {t["elementId"]: _parents(t) for t in types}
            aliases = {f"{t['namespaceUri']}:{t['elementId']}": t["elementId"] for t in types}
            aliases.update({key: key for key in parents})
            if (objects, parents, aliases) == (self.objects, self.parents, self.aliases):
                return
            with connection.transaction():
                connection.execute("SELECT last_position FROM i3x_events.stream_head WHERE singleton FOR UPDATE")
                assigned_ids = {
                    (template, instance): element_id
                    for template, instance, element_id in connection.execute(
                        "SELECT inherited_from, instance_element_id, element_id FROM i3x_events.declaration "
                        "WHERE inherited_from = ANY(%s)", (list(self.templates),)
                    )
                }
                projected = self.project(objects, parents, aliases, assigned_ids)
                reconcile_catalog(connection, EventCatalog(
                    self.catalog.event_types if self.objects is None else (), tuple(projected)
                ))
                # Retain retired identities for history, including those whose
                # former instance no longer exists or no longer has this type.
                effective_ids = [d.element_id for d in projected if d.inherited_from]
                connection.execute(
                    "UPDATE i3x_events.declaration SET status='retired', references_json='[]' "
                    "WHERE inherited_from = ANY(%s) AND NOT (element_id = ANY(%s)) "
                    "AND (status <> 'retired' OR references_json <> '[]')",
                    (list(self.templates), effective_ids),
                )
            self.objects, self.parents, self.aliases = objects, parents, aliases
            self.targets = {d.element_id: {r["targetElementId"] for r in d.references} for d in projected}
            # Also watch configured targets which might reappear after removal.
            for d in self.catalog.declarations:
                self.targets.setdefault(d.element_id, set()).update(r["targetElementId"] for r in d.references)

    def project(self, objects, parents, aliases, assigned_ids):
        configured = {
            (d.inherited_from, d.instance_element_id): d
            for d in self.catalog.declarations if d.inherited_from
        }
        projected = []
        for d in self.catalog.declarations:
            if not d.inherited_from:
                projected.append(replace(d, references=tuple(
                    ref for ref in d.references if ref["targetElementId"] in objects
                )))

        by_type = {}
        for template in self.templates.values():
            by_type.setdefault(template.template_for_type_element_id, []).append(template)
        for object_id, (type_id, display_name) in objects.items():
            seen = set()
            pending = [type_id]
            while pending:
                current = pending.pop()
                if current in seen:
                    continue
                seen.add(current)
                pending.extend(aliases[r] for r in parents.get(current, ()) if r in aliases)
                for template in by_type.get(current, []):
                    key = (template.element_id, object_id)
                    override = configured.get(key)
                    existing_id = assigned_ids.get(key)
                    if override and existing_id and override.element_id != existing_id:
                        raise EventProviderConfigurationError(
                            f"Cannot reassign inherited declaration {existing_id} to {override.element_id}"
                        )
                    references = override.references if override else (
                        {"relationshipTypeElementId": "DeclaredAt", "targetElementId": object_id},
                    )
                    projected.append(replace(
                        template,
                        element_id=override.element_id if override else existing_id or _instance_id(*key),
                        display_name=override.display_name if override else f"{display_name} — {template.display_name}",
                        template_for_type_element_id=None, inherited_from=template.element_id,
                        instance_element_id=object_id,
                        references=tuple(ref for ref in references if ref["targetElementId"] in objects),
                    ))
        return projected
