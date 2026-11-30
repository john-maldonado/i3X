"""Strict configuration loader for immutable Industrial Events catalogs."""

from copy import deepcopy
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import quote

from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from .event_interface import EventProviderConfigurationError
from .revisions import revision


SCHEMA_DIALECT = "https://json-schema.org/draft/2020-12/schema"


@dataclass(frozen=True)
class CatalogEventType:
    element_id: str
    namespace_uri: str
    source_type_id: str
    display_name: str
    version: int
    abstract: bool
    base_type: Optional[Tuple[str, int]]
    effective_schema: Dict[str, Any]
    historical_import: bool


@dataclass(frozen=True)
class CatalogDeclaration:
    element_id: str
    display_name: str
    event_type_id: str
    supported_versions: Tuple[int, ...]
    status: str
    references: Tuple[Mapping[str, str], ...]
    template_for_type_element_id: Optional[str]
    inherited_from: Optional[str]
    instance_element_id: Optional[str]


@dataclass(frozen=True)
class EventCatalog:
    event_types: Tuple[CatalogEventType, ...]
    declarations: Tuple[CatalogDeclaration, ...]


def _configuration_error(detail: str) -> EventProviderConfigurationError:
    return EventProviderConfigurationError(f"Invalid event catalog: {detail}")


def _required_string(item: Mapping[str, Any], name: str, context: str) -> str:
    value = item.get(name)
    if not isinstance(value, str) or not value or value != value.strip():
        raise _configuration_error(f"{context}.{name} must be a non-empty trimmed string")
    if any(not character.isprintable() for character in value):
        raise _configuration_error(f"{context}.{name} must contain only printable characters")
    return value


def _revision(value: Any, context: str) -> int:
    try:
        return revision(value)
    except ValueError as error:
        raise _configuration_error(f"{context}: {error}") from error


def _resource_schema(schema, element_id, version, context):
    """Preserve a schema's local resource boundary when embedded under allOf."""
    uri = f"urn:i3x:event-schema:{quote(element_id, safe='')}:{version}"
    resource = Resource.from_contents(schema, default_specification=DRAFT202012)
    registry = Registry().with_resource(uri, resource).crawl()
    pending = [(resource, registry.resolver(uri).in_subresource(resource))]
    has_reference = False
    while pending:
        current, resolver = pending.pop()
        if isinstance(current.contents, Mapping):
            for keyword in ("$ref", "$dynamicRef"):
                target = current.contents.get(keyword)
                if target is not None:
                    if not isinstance(target, str) or not target.startswith("#"):
                        raise _configuration_error(f"{context} contains unsupported external schema reference")
                    try:
                        resolver.lookup(target)
                    except Exception as error:
                        raise _configuration_error(f"{context} cannot resolve {target!r}") from error
                    has_reference = True
        for child in current.subresources():
            pending.append((child, resolver.in_subresource(child)))
    if has_reference and "$id" not in schema:
        return {**schema, "$id": uri}
    return schema


def load_event_catalog(path: Path) -> EventCatalog:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise _configuration_error(f"cannot read {path}: {error}") from error
    if not isinstance(document, Mapping):
        raise _configuration_error("root must be an object")

    raw_types = document.get("eventTypes", [])
    raw_declarations = document.get("eventDeclarations", [])
    if not isinstance(raw_types, list) or not isinstance(raw_declarations, list):
        raise _configuration_error("eventTypes and eventDeclarations must be arrays")

    pending: Dict[Tuple[str, int], Dict[str, Any]] = {}
    stable_metadata: Dict[str, Tuple[str, str]] = {}
    order: List[Tuple[str, int]] = []
    for index, raw in enumerate(raw_types):
        context = f"eventTypes[{index}]"
        if not isinstance(raw, Mapping):
            raise _configuration_error(f"{context} must be an object")
        element_id = _required_string(raw, "elementId", context)
        version = _revision(raw.get("version"), context)
        key = (element_id, version)
        if key in pending:
            raise _configuration_error(f"duplicate event type version {element_id}@{version}")

        namespace_uri = _required_string(raw, "namespaceUri", context)
        source_type_id = _required_string(raw, "sourceTypeId", context)
        metadata = (namespace_uri, source_type_id)
        if element_id in stable_metadata and stable_metadata[element_id] != metadata:
            raise _configuration_error(
                f"stable metadata changed across versions of event type {element_id}"
            )
        stable_metadata[element_id] = metadata

        schema = raw.get("schema")
        if not isinstance(schema, Mapping):
            raise _configuration_error(f"{context}.schema must be an object-form JSON Schema")
        schema = deepcopy(dict(schema))
        try:
            Draft202012Validator.check_schema(schema)
        except Exception as error:
            raise _configuration_error(f"{context}.schema is invalid: {error}") from error

        schema = _resource_schema(schema, element_id, version, context)

        base_type = raw.get("baseType")
        base_key = None
        if base_type is not None:
            if not isinstance(base_type, Mapping):
                raise _configuration_error(f"{context}.baseType must be an object")
            base_key = (
                _required_string(base_type, "elementId", f"{context}.baseType"),
                _revision(base_type.get("version"), f"{context}.baseType"),
            )
            if base_key == key:
                raise _configuration_error(f"event type {element_id}@{version} cannot inherit itself")

        historical_import = raw.get("historicalImport", False)
        if type(historical_import) is not bool:
            raise _configuration_error(f"{context}.historicalImport must be boolean")
        abstract = raw.get("abstract", False)
        if not isinstance(abstract, bool):
            raise _configuration_error(f"{context}.abstract must be boolean")
        pending[key] = {
            "element_id": element_id,
            "namespace_uri": namespace_uri,
            "source_type_id": source_type_id,
            "display_name": _required_string(raw, "displayName", context),
            "version": version,
            "abstract": abstract,
            "historical_import": historical_import,
            "base_type": base_key,
            "schema": schema,
        }
        order.append(key)

    resolved: Dict[Tuple[str, int], CatalogEventType] = {}
    resolution_order: List[CatalogEventType] = []
    resolving: set[Tuple[str, int]] = set()

    def resolve(key: Tuple[str, int]) -> CatalogEventType:
        if key in resolved:
            return resolved[key]
        if key in resolving:
            raise _configuration_error(f"event type inheritance cycle at {key[0]}@{key[1]}")
        item = pending.get(key)
        if item is None:
            raise _configuration_error(f"unknown base event type {key[0]}@{key[1]}")
        resolving.add(key)
        all_of: List[Dict[str, Any]] = [{"type": "object"}]
        if item["base_type"] is not None:
            all_of.append(resolve(item["base_type"]).effective_schema)
        all_of.append(item["schema"])
        effective_schema = {"$schema": SCHEMA_DIALECT, "allOf": all_of}
        try:
            Draft202012Validator.check_schema(effective_schema)
        except Exception as error:
            raise _configuration_error(
                f"effective schema for {key[0]}@{key[1]} is invalid: {error}"
            ) from error
        value = CatalogEventType(
            element_id=item["element_id"],
            namespace_uri=item["namespace_uri"],
            source_type_id=item["source_type_id"],
            display_name=item["display_name"],
            version=item["version"],
            abstract=item["abstract"],
            base_type=item["base_type"],
            effective_schema=effective_schema,
            historical_import=item["historical_import"],
        )
        resolving.remove(key)
        resolved[key] = value
        resolution_order.append(value)
        return value

    for key in order:
        resolve(key)
    event_types = tuple(resolution_order)

    declarations: List[CatalogDeclaration] = []
    declarations_by_id: Dict[str, CatalogDeclaration] = {}
    versions_by_type: Dict[str, set[int]] = {}
    for event_type in event_types:
        versions_by_type.setdefault(event_type.element_id, set()).add(event_type.version)

    for index, raw in enumerate(raw_declarations):
        context = f"eventDeclarations[{index}]"
        if not isinstance(raw, Mapping):
            raise _configuration_error(f"{context} must be an object")
        element_id = _required_string(raw, "elementId", context)
        if element_id in declarations_by_id:
            raise _configuration_error(f"duplicate declaration {element_id}")
        event_type_id = _required_string(raw, "eventTypeId", context)
        if event_type_id not in versions_by_type:
            raise _configuration_error(f"{context} references unknown event type {event_type_id}")
        supported = raw.get("supportedVersions", [])
        if not isinstance(supported, list):
            raise _configuration_error(f"{context}.supportedVersions must be a revision array")
        supported = [_revision(v, f"{context}.supportedVersions") for v in supported]
        if len(set(supported)) != len(supported):
            raise _configuration_error(f"{context}.supportedVersions contains duplicates")
        unknown_versions = set(supported) - versions_by_type[event_type_id]
        if unknown_versions:
            raise _configuration_error(
                f"{context} references unknown versions {sorted(unknown_versions)}"
            )
        status = raw.get("status", "active")
        if status not in {"active", "retired"}:
            raise _configuration_error(f"{context}.status must be active or retired")

        raw_references = raw.get("references", [])
        if not isinstance(raw_references, list):
            raise _configuration_error(f"{context}.references must be an array")
        references: List[Mapping[str, str]] = []
        for reference_index, reference in enumerate(raw_references):
            reference_context = f"{context}.references[{reference_index}]"
            if not isinstance(reference, Mapping):
                raise _configuration_error(f"{reference_context} must be an object")
            references.append(
                {
                    "relationshipTypeElementId": _required_string(
                        reference, "relationshipTypeElementId", reference_context
                    ),
                    "targetElementId": _required_string(
                        reference, "targetElementId", reference_context
                    ),
                }
            )

        template_for = raw.get("templateForTypeElementId")
        inherited_from = raw.get("inheritedFrom")
        instance_id = raw.get("instanceElementId")
        for name, value in (
            ("templateForTypeElementId", template_for),
            ("inheritedFrom", inherited_from),
            ("instanceElementId", instance_id),
        ):
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise _configuration_error(f"{context}.{name} must be a non-empty string")
        if (inherited_from is None) != (instance_id is None):
            raise _configuration_error(
                f"{context} must provide inheritedFrom and instanceElementId together"
            )
        if template_for is not None and inherited_from is not None:
            raise _configuration_error(f"{context} cannot be a template and inherited instance")
        if inherited_from is not None and not any(
            reference["relationshipTypeElementId"] == "DeclaredAt"
            and reference["targetElementId"] == instance_id
            for reference in references
        ):
            raise _configuration_error(
                f"{context} inherited declaration must include a DeclaredAt reference "
                "to its instanceElementId"
            )

        declaration = CatalogDeclaration(
            element_id=element_id,
            display_name=_required_string(raw, "displayName", context),
            event_type_id=event_type_id,
            supported_versions=tuple(supported),
            status=status,
            references=tuple(references),
            template_for_type_element_id=template_for,
            inherited_from=inherited_from,
            instance_element_id=instance_id,
        )
        declarations.append(declaration)
        declarations_by_id[element_id] = declaration

    for declaration in declarations:
        if declaration.inherited_from is None:
            continue
        parent = declarations_by_id.get(declaration.inherited_from)
        if parent is None:
            raise _configuration_error(
                f"declaration {declaration.element_id} inherits unknown declaration "
                f"{declaration.inherited_from}"
            )
        if parent.template_for_type_element_id is None:
            raise _configuration_error(
                f"declaration {declaration.element_id} must inherit from a template"
            )
        if parent.event_type_id != declaration.event_type_id:
            raise _configuration_error(
                f"declaration {declaration.element_id} changes inherited event type"
            )

    ordered_declarations = tuple(
        [item for item in declarations if item.inherited_from is None]
        + [item for item in declarations if item.inherited_from is not None]
    )
    return EventCatalog(event_types=event_types, declarations=ordered_declarations)
