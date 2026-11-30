# Industrial Events extension (unofficial)

Working proposal against stable i3X 1.0, intended for potential vNext discussion. Not an approved CESMII standard. See the [RFC](i3x-events-rfc-v0.4.md) and [OpenAPI contract](i3x-events-openapi-v0.4.yaml).

The [demo implementation plan](../../../demo/server/event_sources/README.md) contains a proposed PostgreSQL adapter and semantic tests. The demo HTTP server is not yet extended. Keep event providers independent from the existing object data-source interfaces; reuse the host namespace/object catalog and response conventions. Register an opt-in `routers/events.py`, extend `models.py` and `routers/info.py` only when supported capabilities are actually implemented, and preserve existing object behavior and the official conformance suite. An event provider failure must not silently switch to an empty or volatile store.

Hierarchy mounting is defined in RFC section 2.1. Servers advertising declarations MUST support object-centric discovery through the existing `relatedElementId` selector; explorers SHOULD project those mounts beside the associated objects while preserving canonical declaration identity. This does not change core object composition or require historical occurrences in the tree.

The draft remains subject to formal OpenAPI validation and live conformance testing. No production deployment is implied.
