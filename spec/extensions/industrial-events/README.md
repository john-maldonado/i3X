# Industrial Events extension (unofficial)

Working proposal against stable i3X 1.0, intended for potential vNext discussion. Not an approved CESMII standard. See the [RFC](i3x-events-rfc-v0.4.md) and [OpenAPI contract](i3x-events-openapi-v0.4.yaml).

The [demo implementation and operating notes](../../../demo/server/event_sources/README.md)
describe the opt-in PostgreSQL adapter. Catalog discovery, durable publication,
individual retrieval, structured filters, and stable historical pagination are now
implemented in the existing FastAPI demo server, together with reliable sync
subscriptions, replay/resume, explicit cumulative acknowledgments, and multiplexed
SSE. `/info` advertises the verified baseline and optional PostgreSQL capabilities
when enabled. Event providers remain independent from the existing object data-source
interfaces, and provider failure never silently switches to an empty or volatile
store.

Hierarchy mounting is defined in RFC section 2.1. Servers advertising declarations MUST support object-centric discovery through the existing `relatedElementId` selector; explorers SHOULD project those mounts beside the associated objects while preserving canonical declaration identity. This does not change core object composition or require historical occurrences in the tree.

The draft remains subject to formal OpenAPI validation and live conformance testing. No production deployment is implied.
