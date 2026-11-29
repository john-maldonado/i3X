import pytest

from event_sources.event_interface import EventProviderError
from event_sources.filtering import (
    canonicalize_filter,
    fingerprint,
    matches_filter,
)


EVENT = {
    "namespaceUri": "urn:test",
    "eventType": {"elementId": "Derived", "version": "2.0.0"},
    "declarationId": "declaration-1",
    "relatedElementIds": ["machine-1"],
    "source": "scada",
    "correlationId": "work-order-1",
    "causationId": None,
    "payload": {
        "count": 2,
        "ratio": 2.0,
        "active": True,
        "nested": {"a/b": "value", "nullable": None},
        "items": [10, 20],
    },
}


def test_selector_order_duplicates_and_defaults_are_canonical_equivalents():
    left = canonicalize_filter(
        {
            "eventTypeIds": ["B", "A", "A"],
            "predicates": [
                {"path": "/payload/count", "operator": "in", "value": [2, 1, 2]},
                {"path": "/payload/active", "operator": "eq", "value": True},
            ],
        }
    )
    right = canonicalize_filter(
        {
            "includeDerivedTypes": False,
            "eventTypeIds": ["A", "B"],
            "predicates": [
                {"path": "/payload/active", "operator": "eq", "value": True},
                {"path": "/payload/count", "operator": "in", "value": [1.0, 2.0]},
            ],
        }
    )
    assert left == right
    assert fingerprint(left) == fingerprint(right)


def test_omitted_selector_differs_from_empty_selector():
    omitted = canonicalize_filter({})
    empty = canonicalize_filter({"eventTypeIds": []})
    assert fingerprint(omitted) != fingerprint(empty)
    assert matches_filter(EVENT, omitted)
    assert not matches_filter(EVENT, empty)


def test_derived_matching_applies_only_to_event_type_ids():
    derived = canonicalize_filter(
        {"eventTypeIds": ["Base"], "includeDerivedTypes": True}
    )
    assert matches_filter(EVENT, derived, ancestor_type_ids=["Base"])
    exact_version = canonicalize_filter(
        {
            "typeVersions": [{"elementId": "Base", "version": "1.0.0"}],
            "includeDerivedTypes": True,
        }
    )
    assert not matches_filter(EVENT, exact_version, ancestor_type_ids=["Base"])


@pytest.mark.parametrize(
    "predicate,expected",
    [
        ({"path": "/payload/count", "operator": "eq", "value": 2.0}, True),
        ({"path": "/payload/count", "operator": "eq", "value": True}, False),
        ({"path": "/payload/count", "operator": "gt", "value": 1}, True),
        ({"path": "/payload/count", "operator": "lte", "value": 2}, True),
        ({"path": "/payload/count", "operator": "in", "value": [1, 2]}, True),
        ({"path": "/payload/missing", "operator": "ne", "value": 1}, False),
        ({"path": "/payload/missing", "operator": "exists", "value": False}, True),
        ({"path": "/payload/nested/nullable", "operator": "exists", "value": True}, True),
        ({"path": "/payload/nested/a~1b", "operator": "eq", "value": "value"}, True),
        ({"path": "/payload/items/1", "operator": "eq", "value": 20}, True),
    ],
)
def test_predicate_semantics(predicate, expected):
    value = canonicalize_filter({"predicates": [predicate]})
    assert matches_filter(EVENT, value) is expected


@pytest.mark.parametrize(
    "predicate",
    [
        {"path": "/other/count", "operator": "eq", "value": 2},
        {"path": "/payload/bad~2escape", "operator": "eq", "value": 2},
        {"path": "/payload/count", "operator": "in", "value": 2},
        {"path": "/payload/count", "operator": "exists", "value": "yes"},
        {"path": "/payload/count", "operator": "unknown", "value": 2},
    ],
)
def test_invalid_predicates_are_rejected(predicate):
    with pytest.raises(EventProviderError) as error:
        canonicalize_filter({"predicates": [predicate]})
    assert (error.value.status, error.value.code) == (422, "INVALID_FILTER")
