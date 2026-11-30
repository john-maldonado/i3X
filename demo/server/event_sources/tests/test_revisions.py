import json
import os
from uuid import uuid4

import psycopg
import pytest
from jsonschema import Draft202012Validator
from pydantic import TypeAdapter, ValidationError

from event_sources.catalog import load_event_catalog
from event_sources.event_interface import (
    EventProviderConfigurationError,
    EventProviderError,
)
from event_sources.filtering import canonicalize_filter
from event_sources.models import EventTypeRefModel
from event_sources.postgres.catalog_store import reconcile_catalog
from event_sources.revisions import QueryRevision


def definition(identifier, version, **changes):
    return dict(
        elementId=identifier,
        namespaceUri="urn:synthetic:revisions",
        sourceTypeId=identifier,
        version=version,
        displayName=identifier,
        schema={"type": "object"},
        **changes,
    )


def catalog(tmp_path, *types):
    p = tmp_path / "catalog.json"
    p.write_text(json.dumps({"eventTypes": types}), encoding="utf-8")
    return load_event_catalog(p)


@pytest.mark.parametrize(
    "value", [0, -1, 2147483648, "1", "1.0.0", "rev-A", True, False, 1.5, None]
)
def test_invalid_revisions_at_all_json_boundaries(tmp_path, value):
    entry = {"elementId": "T", "version": value}
    with pytest.raises(ValidationError):
        EventTypeRefModel.model_validate(entry)
    with pytest.raises(EventProviderError):
        canonicalize_filter({"typeVersions": [entry]})
    with pytest.raises(EventProviderConfigurationError):
        catalog(tmp_path, definition("T", value))


def test_integer_query_and_json_revisions():
    for n in (1, 3, 2147483647):
        assert EventTypeRefModel(elementId="T", version=n).version == n
        assert TypeAdapter(QueryRevision).validate_python(str(n)) == n
    assert EventTypeRefModel(elementId="T", version=1.0).version == 1
    for text in ("0", "1.0", "1e0", "+1", " 1", "true", "2147483648"):
        with pytest.raises(ValidationError):
            TypeAdapter(QueryRevision).validate_python(text)


def test_exact_inherited_resources_keep_local_definitions(tmp_path):
    parent = definition("Parent", 7)
    parent["schema"] = {
        "$defs": {"value": {"type": "string"}},
        "required": ["old"],
        "properties": {"old": {"$ref": "#/$defs/value"}},
    }
    child = definition("Child", 1, baseType={"elementId": "Parent", "version": 7})
    child["schema"] = {
        "$defs": {"value": {"type": "integer"}},
        "required": ["new"],
        "properties": {"new": {"$ref": "#/$defs/value"}},
    }
    values = catalog(tmp_path, child, definition("Parent", 8), parent).event_types
    validator = Draft202012Validator(
        next(t.effective_schema for t in values if t.element_id == "Child")
    )
    assert validator.is_valid({"old": "pump", "new": 4})
    assert not validator.is_valid({"old": 4, "new": "pump"})
    del parent["schema"]["$defs"]
    with pytest.raises(EventProviderConfigurationError, match="cannot resolve"):
        catalog(tmp_path, parent)


@pytest.mark.skipif(
    not os.getenv("I3X_EVENTS_TEST_DATABASE_URL"), reason="PostgreSQL required"
)
def test_atomic_monotonic_assignments_and_immutable_schema(tmp_path):
    name = "synthetic-" + uuid4().hex
    first, third = definition(name, 1), definition(name, 3)
    third["schema"] = {"type": "object", "required": ["newField"]}
    with psycopg.connect(
        os.environ["I3X_EVENTS_TEST_DATABASE_URL"], autocommit=True
    ) as db:
        reconcile_catalog(db, catalog(tmp_path, third, first))
        reconcile_catalog(db, catalog(tmp_path, first, third, definition(name, 7)))
        with pytest.raises(EventProviderConfigurationError, match="previous maximum"):
            reconcile_catalog(
                db, catalog(tmp_path, definition(name, 9), definition(name, 2))
            )
        third["schema"] = {"type": "object"}
        with pytest.raises(EventProviderConfigurationError, match="Immutable"):
            reconcile_catalog(db, catalog(tmp_path, third))
        versions = db.execute(
            "SELECT version FROM i3x_events.event_type_version "
            "WHERE element_id=%s ORDER BY version",
            (name,),
        ).fetchall()
        assert versions == [(1,), (3,), (7,)]
        # A trusted provisioning manifest may import a revision assigned in a
        # historical registry. That flag never permits modifying an existing one.
        reconcile_catalog(
            db, catalog(tmp_path, definition(name, 2, historicalImport=True))
        )
        third["historicalImport"] = True
        with pytest.raises(EventProviderConfigurationError, match="Immutable"):
            reconcile_catalog(db, catalog(tmp_path, third))
