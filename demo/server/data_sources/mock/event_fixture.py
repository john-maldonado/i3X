"""Object-side provisioning for the bundled manufacturing event catalog."""

from pathlib import Path

from ..manager import DataSourceManager
from .mock_data_source import MockDataSource


def install_manufacturing_objects(source, event_config):
    """Expose the fixture through the same mock sources as ordinary objects."""
    server = Path(__file__).resolve().parents[2]
    catalog = event_config.get("provider", {}).get("config", {}).get("catalog_path")
    if not catalog or (server / catalog).resolve() != server / "event_sources/fixtures/manufacturing.json":
        return

    cell = "conformance.mount.cell"
    mixer_type = "conformance.mount.MixerType"
    mixer_ids = ["conformance.mount.mixer1", "conformance.mount.mixer2"]
    namespace = "urn:i3x:conformance"
    sources = source.data_sources.values() if isinstance(source, DataSourceManager) else [source]
    for mock in sources:
        if not isinstance(mock, MockDataSource):
            continue
        # Mock instances normally share I3X_DATA. Extend the lists on this
        # source only, so a later core-only server has the upstream model.
        mock.data = {
            **mock.data,
            "namespaces": [*mock.data["namespaces"], {"uri": namespace, "displayName": "Manufacturing Demo"}],
            "objectTypes": [*mock.data["objectTypes"], {
                "elementId": mixer_type, "displayName": "Mixer", "namespaceUri": namespace,
                "sourceTypeId": "MixerType", "schema": {"type": "object"},
            }],
            "instances": [*mock.data["instances"], {
                "elementId": cell, "displayName": "Mixing Cell", "typeElementId": "work-center-type",
                "parentId": None, "isComposition": False, "relationships": {"HasChildren": mixer_ids},
            }, *[{
                "elementId": element_id, "displayName": f"Mixer {index}", "typeElementId": mixer_type,
                "parentId": cell, "isComposition": False, "relationships": {"HasParent": cell},
            } for index, element_id in enumerate(mixer_ids, 1)]],
        }
