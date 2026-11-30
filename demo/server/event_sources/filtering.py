"""Canonical structured filters shared by history and subscriptions."""

from decimal import Decimal, InvalidOperation
import hashlib
import json
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple

from .event_interface import EventProviderError
from .revisions import revision


SELECTOR_FIELDS = (
    "namespaceUris",
    "eventTypeIds",
    "declarationIds",
    "relatedElementIds",
    "sources",
    "correlationIds",
    "causationIds",
)
MISSING = object()


def _invalid(detail: str) -> EventProviderError:
    return EventProviderError(422, "INVALID_FILTER", detail)


def _canonical_number(value: Any) -> str:
    try:
        number = Decimal(str(value))
    except InvalidOperation as error:
        raise _invalid("Filter numbers must be finite JSON numbers") from error
    if not number.is_finite():
        raise _invalid("Filter numbers must be finite JSON numbers")
    normalized = number.normalize()
    if normalized == 0:
        normalized = Decimal(0)
    return format(normalized, "f")


def canonical_json_value(value: Any) -> Any:
    """Type-tag values so booleans stay distinct and numbers compare exactly."""

    if value is None:
        return ["null"]
    if isinstance(value, bool):
        return ["boolean", value]
    if isinstance(value, (int, float, Decimal)):
        return ["number", _canonical_number(value)]
    if isinstance(value, str):
        return ["string", value]
    if isinstance(value, list):
        return ["array", [canonical_json_value(item) for item in value]]
    if isinstance(value, Mapping):
        return [
            "object",
            [
                [str(key), canonical_json_value(item)]
                for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
            ],
        ]
    raise _invalid(f"Unsupported filter JSON value type: {type(value).__name__}")


def _canonical_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise _invalid(f"{field} values must be non-empty strings")
    return value


def _parse_pointer(path: Any) -> Tuple[str, ...]:
    if not isinstance(path, str) or not path.startswith("/payload/"):
        raise _invalid("Predicate path must begin with /payload/")
    parts = []
    for raw in path.split("/")[2:]:
        index = 0
        decoded = ""
        while index < len(raw):
            if raw[index] != "~":
                decoded += raw[index]
                index += 1
                continue
            if index + 1 >= len(raw) or raw[index + 1] not in {"0", "1"}:
                raise _invalid(f"Invalid JSON Pointer escape in predicate path {path!r}")
            decoded += "~" if raw[index + 1] == "0" else "/"
            index += 2
        parts.append(decoded)
    return tuple(parts)


def canonicalize_filter(value: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    source = dict(value or {})
    canonical: Dict[str, Any] = {}
    for field in SELECTOR_FIELDS:
        if field not in source:
            continue
        selected = source[field]
        if not isinstance(selected, list):
            raise _invalid(f"{field} must be an array")
        canonical[field] = sorted(
            {_canonical_text(item, field) for item in selected}
        )

    if "typeVersions" in source:
        selected = source["typeVersions"]
        if not isinstance(selected, list):
            raise _invalid("typeVersions must be an array")
        versions = set()
        for item in selected:
            if not isinstance(item, Mapping):
                raise _invalid("typeVersions entries must be objects")
            try:
                selected_revision = revision(item.get("version"))
            except ValueError as error:
                raise _invalid(str(error)) from error
            versions.add(
                (
                    _canonical_text(item.get("elementId"), "typeVersions.elementId"),
                    selected_revision,
                )
            )
        canonical["typeVersions"] = [
            {"elementId": element_id, "version": version}
            for element_id, version in sorted(versions)
        ]

    include_derived = source.get("includeDerivedTypes", False)
    if not isinstance(include_derived, bool):
        raise _invalid("includeDerivedTypes must be boolean")
    canonical["includeDerivedTypes"] = include_derived

    predicates = source.get("predicates", [])
    if not isinstance(predicates, list):
        raise _invalid("predicates must be an array")
    normalized_predicates: Dict[str, Dict[str, Any]] = {}
    for predicate in predicates:
        if not isinstance(predicate, Mapping):
            raise _invalid("Predicate entries must be objects")
        path = predicate.get("path")
        _parse_pointer(path)
        operator = predicate.get("operator")
        if operator not in {"eq", "ne", "gt", "gte", "lt", "lte", "in", "exists"}:
            raise _invalid(f"Unsupported predicate operator {operator!r}")
        if "value" not in predicate:
            raise _invalid("Predicate value is required")
        operand = predicate["value"]
        if operator == "in":
            if not isinstance(operand, list):
                raise _invalid("The in operator requires an array value")
            values = {canonical_dumps(canonical_json_value(item)): item for item in operand}
            operand = [values[key] for key in sorted(values)]
        if operator == "exists" and not isinstance(operand, bool):
            raise _invalid("The exists operator requires a boolean value")
        normalized = {
            "path": path,
            "operator": operator,
            "value": canonical_json_value(operand),
        }
        normalized_predicates[canonical_dumps(normalized)] = normalized
    canonical["predicates"] = [
        normalized_predicates[key] for key in sorted(normalized_predicates)
    ]
    return canonical


def canonical_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def fingerprint(value: Any) -> str:
    return hashlib.sha256(canonical_dumps(value).encode("utf-8")).hexdigest()


def json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, (int, float, Decimal)) and isinstance(
        right, (int, float, Decimal)
    ):
        return Decimal(str(left)) == Decimal(str(right))
    if type(left) is not type(right):
        return False
    if isinstance(left, list):
        return len(left) == len(right) and all(
            json_equal(a, b) for a, b in zip(left, right)
        )
    if isinstance(left, Mapping):
        return left.keys() == right.keys() and all(
            json_equal(left[key], right[key]) for key in left
        )
    return left == right


def _resolve_pointer(payload: Mapping[str, Any], parts: Sequence[str]) -> Any:
    current: Any = payload
    for part in parts:
        if isinstance(current, Mapping):
            if part not in current:
                return MISSING
            current = current[part]
        elif isinstance(current, list):
            if part == "-" or not part.isdigit():
                return MISSING
            index = int(part)
            if index >= len(current):
                return MISSING
            current = current[index]
        else:
            return MISSING
    return current


def _ordered_compare(left: Any, right: Any, operator: str) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return False
    if isinstance(left, (int, float, Decimal)) and isinstance(
        right, (int, float, Decimal)
    ):
        left_value: Any = Decimal(str(left))
        right_value: Any = Decimal(str(right))
    elif isinstance(left, str) and isinstance(right, str):
        left_value, right_value = left, right
    else:
        return False
    return {
        "gt": left_value > right_value,
        "gte": left_value >= right_value,
        "lt": left_value < right_value,
        "lte": left_value <= right_value,
    }[operator]


def _decode_canonical_value(value: Any) -> Any:
    kind = value[0]
    if kind == "null":
        return None
    if kind in {"boolean", "string"}:
        return value[1]
    if kind == "number":
        return Decimal(value[1])
    if kind == "array":
        return [_decode_canonical_value(item) for item in value[1]]
    if kind == "object":
        return {key: _decode_canonical_value(item) for key, item in value[1]}
    raise _invalid("Invalid canonical predicate value")


def _matches_predicate(payload: Mapping[str, Any], predicate: Mapping[str, Any]) -> bool:
    candidate = _resolve_pointer(payload, _parse_pointer(predicate["path"]))
    operator = predicate["operator"]
    operand = _decode_canonical_value(predicate["value"])
    if operator == "exists":
        return (candidate is not MISSING) is operand
    if candidate is MISSING:
        return False
    if operator == "eq":
        return json_equal(candidate, operand)
    if operator == "ne":
        return not json_equal(candidate, operand)
    if operator == "in":
        return any(json_equal(candidate, item) for item in operand)
    return _ordered_compare(candidate, operand, operator)


def matches_filter(
    event: Mapping[str, Any],
    canonical_filter: Mapping[str, Any],
    ancestor_type_ids: Iterable[str] = (),
) -> bool:
    def selected(field: str, candidate: Any) -> bool:
        return field not in canonical_filter or candidate in canonical_filter[field]

    if not selected("namespaceUris", event["namespaceUri"]):
        return False
    if "eventTypeIds" in canonical_filter:
        allowed = canonical_filter["eventTypeIds"]
        matches_type = event["eventType"]["elementId"] in allowed
        if canonical_filter["includeDerivedTypes"]:
            matches_type = matches_type or bool(set(ancestor_type_ids) & set(allowed))
        if not matches_type:
            return False
    if "typeVersions" in canonical_filter and event["eventType"] not in canonical_filter[
        "typeVersions"
    ]:
        return False
    if not selected("declarationIds", event.get("declarationId")):
        return False
    if "relatedElementIds" in canonical_filter and not (
        set(event.get("relatedElementIds", []))
        & set(canonical_filter["relatedElementIds"])
    ):
        return False
    if not selected("sources", event["source"]):
        return False
    if not selected("correlationIds", event.get("correlationId")):
        return False
    if not selected("causationIds", event.get("causationId")):
        return False
    return all(
        _matches_predicate(event["payload"], predicate)
        for predicate in canonical_filter["predicates"]
    )
