import os
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

import app as server
from data_sources.mock.mock_data_source import MockDataSource


@pytest.mark.skipif(not os.getenv("I3X_EVENTS_TEST_DATABASE_URL"), reason="disposable PostgreSQL required")
def test_dynamic_template_materialization_and_stable_identity(monkeypatch):
    catalog = Path(__file__).resolve().parents[1] / "fixtures/manufacturing.json"
    monkeypatch.delitem(server.config, "data_sources", raising=False)
    monkeypatch.setitem(server.config, "data_source", {"type": "mock", "config": {}})
    monkeypatch.setitem(server.config, "events", {
        "enabled": True,
        "provider": {"type": "postgres", "config": {
            "dsn_env": "I3X_EVENTS_TEST_DATABASE_URL", "catalog_path": str(catalog),
        }},
    })
    identifier = "synthetic-mixer-" + uuid4().hex
    derived_type = identifier + "-type"

    def mounts(client, **selector):
        response = client.get("/eventdeclarations", params=selector)
        assert response.status_code == 200, response.text
        return response.json()["result"]

    def add_derived_mixer(source):
        source.data["objectTypes"].append({
            "elementId": derived_type, "displayName": "Precision mixer",
            "namespaceUri": "urn:i3x:conformance", "sourceTypeId": derived_type,
            "schema": {"type": "object"}, "related": {
                "relationshipType": "InheritsFrom", "types": ["urn:i3x:conformance:conformance.mount.MixerType"],
            },
        })
        mixer = {"elementId": identifier, "displayName": "Synthetic precision mixer",
                 "typeElementId": derived_type, "parentId": "conformance.mount.cell", "isComposition": False}
        source.data["instances"].append(mixer)
        return mixer

    with TestClient(server.app) as client:
        objects = {o["elementId"]: o for o in client.get("/objects").json()["result"]}
        cell = objects["conformance.mount.cell"]
        children = client.post("/objects/related", json={"elementIds": [cell["elementId"]],
                                                         "relationshipType": "HasChildren"}).json()
        assert {row["object"]["elementId"] for row in children["results"][0]["result"]} == {
            "conformance.mount.mixer1", "conformance.mount.mixer2",
        }
        assert {d["elementId"] for d in mounts(client, relatedElementId="pump-101")} == {"pump-101-machine-alarm"}
        assert any(d.get("inheritedFrom") == "work-center-machine-alarm-template"
                   for d in mounts(client, relatedElementId="pump-station"))

        source = client.app.state.data_source
        mixer = add_derived_mixer(source)
        [declaration] = mounts(client, relatedElementId=identifier)
        assert declaration["inheritedFrom"] == "conformance.mount.template"
        assert declaration["instanceElementId"] == identifier
        assert declaration["supportedVersions"] == [1, 2]
        assert declaration["references"] == [{"relationshipTypeElementId": "DeclaredAt", "targetElementId": identifier}]
        declaration_id = declaration["elementId"]
        mixer["parentId"] = "pump-station"
        assert mounts(client, relatedElementId=identifier) == [declaration]
        assert mounts(client, declarationId=declaration_id) == [declaration]
        source.data["instances"].remove(mixer)
        assert mounts(client, relatedElementId=identifier) == []
        [retired] = mounts(client, declarationId=declaration_id)
        assert retired["status"] == "retired" and retired["references"] == []

    with TestClient(server.app) as restarted:
        add_derived_mixer(restarted.app.state.data_source)
        assert mounts(restarted, relatedElementId=identifier) == [declaration]
    assert MockDataSource().get_instance_by_id("conformance.mount.cell") is None
