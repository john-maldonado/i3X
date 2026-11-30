import json
from pathlib import Path

from jsonschema import Draft202012Validator
from pydantic import ValidationError
import pytest

from event_sources.catalog import load_event_catalog
from event_sources.event_interface import EventProviderConfigurationError
from event_sources.models import PublishEventModel


FIXTURE = (
    Path(__file__).resolve().parents[1] / "fixtures" / "manufacturing.json"
)


def test_manufacturing_catalog_materializes_inheritance_and_declarations():
    catalog = load_event_catalog(FIXTURE)
    assert len(catalog.event_types) == 4
    alarm = next(
        event_type
        for event_type in catalog.event_types
        if event_type.element_id == "demo.MachineAlarm"
    )
    assert alarm.base_type == ("demo.EquipmentEvent", "1.0.0")
    validator = Draft202012Validator(alarm.effective_schema)
    assert validator.is_valid(
        {"equipmentId": "pump-101", "severity": 3, "message": "High vibration"}
    )
    assert not validator.is_valid({"severity": 3, "message": "Missing base field"})

    effective = next(
        declaration
        for declaration in catalog.declarations
        if declaration.element_id == "pump-101-machine-alarm"
    )
    assert effective.inherited_from == "machine-alarm-template"
    assert effective.instance_element_id == "pump-101"


def test_boolean_json_schema_is_rejected(tmp_path):
    document = json.loads(FIXTURE.read_text(encoding="utf-8"))
    document["eventTypes"][0]["schema"] = True
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(EventProviderConfigurationError, match="object-form"):
        load_event_catalog(path)


def test_inherited_declaration_requires_matching_declared_at_mount(tmp_path):
    document = json.loads(FIXTURE.read_text(encoding="utf-8"))
    effective = next(
        declaration
        for declaration in document["eventDeclarations"]
        if declaration.get("inheritedFrom") is not None
    )
    effective["references"] = [
        {
            "relationshipTypeElementId": "CausedBy",
            "targetElementId": effective["instanceElementId"],
        }
    ]
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(EventProviderConfigurationError, match="DeclaredAt"):
        load_event_catalog(path)


def test_inheritance_cycle_is_rejected(tmp_path):
    document = {
        "eventTypes": [
            {
                "elementId": "A",
                "namespaceUri": "urn:test",
                "sourceTypeId": "A",
                "displayName": "A",
                "version": "1.0.0",
                "baseType": {"elementId": "B", "version": "1.0.0"},
                "schema": {"type": "object"},
            },
            {
                "elementId": "B",
                "namespaceUri": "urn:test",
                "sourceTypeId": "B",
                "displayName": "B",
                "version": "1.0.0",
                "baseType": {"elementId": "A", "version": "1.0.0"},
                "schema": {"type": "object"},
            },
        ]
    }
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(EventProviderConfigurationError, match="cycle"):
        load_event_catalog(path)


@pytest.mark.parametrize("event_id", ["bad/id", " leading", "trailing ", "bad\nline"])
def test_publish_model_rejects_non_path_safe_event_ids(event_id):
    with pytest.raises(ValidationError):
        PublishEventModel.model_validate(
            {
                "eventId": event_id,
                "eventType": {"elementId": "T", "version": "1.0.0"},
                "source": "test",
                "occurredAt": "2026-11-29T12:00:00Z",
                "payload": {},
            }
        )


@pytest.mark.parametrize("payload", [None, [], 1, "value"])
def test_publish_model_requires_object_payload(payload):
    with pytest.raises(ValidationError):
        PublishEventModel.model_validate(
            {
                "eventId": "event-1",
                "eventType": {"elementId": "T", "version": "1.0.0"},
                "source": "test",
                "occurredAt": "2026-11-29T12:00:00Z",
                "payload": payload,
            }
        )
