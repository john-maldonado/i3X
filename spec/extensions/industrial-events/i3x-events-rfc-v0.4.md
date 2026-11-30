# i3X Industrial Events Extension

**Unofficial draft RFC 0.4.0 | 2026-11-29 | Target: i3X vNext**

Companion contract: `i3x-events-openapi-v0.4.yaml`. MUST, SHOULD and MAY express normative requirements of this proposal, not existing CESMII requirements.

## 1. Scope and design decisions

Expose discrete industrial occurrences through a transport-independent HTTP/JSON API. Events are not mutable object values. The service abstracts a Kafka, NATS JetStream, database or equivalent backend; it does not standardize broker internals or perform complex event processing. Existing i3X clients remain unaffected. Event types are siblings of object types; both reuse namespaces and schema conventions. Association with the address space is optional. Historical event occurrences need not appear in ordinary object browsing. Event declarations are distinct from occurrences: where a declaration has a contextual association, declaration-capable servers MUST support object-centric discovery as defined in section 2.1.

## 2. Information model

- EventType: stable elementId, namespaceUri, sourceTypeId, displayName, mandatory immutable integer version and effective JSON Schema (draft 2020-12). Event schemas MUST use object-form JSON Schema documents; boolean schemas are unsupported. Optional baseType pins a specific parent version. Abstract types cannot be published. Single inheritance only; cycles prohibited. Derived payload schema MUST enforce all ancestor constraints, e.g. using allOf. Effective schema MUST be self-contained or resolve references from accessible immutable definitions. Servers retain schemas as long as occurrences reference them. Version identity and compatibility are governed by section 2.2; clients may select all versions or pin versions.
- EventDeclaration: independently identifiable optional contract for an expected event type, not a producer, component or guarantee of an occurrence. It MAY stand alone or have zero or more typed associations to objects, using the proposed inverse pair HasEventDeclaration / DeclaredAt. Associations do not affect object value schemas or ordinary composition. A declaration refers to the stable event type identifier, not a version, and advertises currently supported versions. Each event occurrence pins its exact schema version in the envelope. Omitted version filters accept future versions; consumers may explicitly pin versions. Object type templates yield effective declarations with stable, distinct per-instance IDs and inheritedFrom references; no overrides in this draft. Retiring a declaration prevents new publication to it, but preserves historical interpretation and active registrations; identical retries of accepted events remain idempotent. Do not reuse retired identifiers for different declarations. Retained occurrences and their referenced schemas and declaration identities remain resolvable subject to authorization.
- Event: immutable occurrence with a server-wide unique eventId, type reference, source (opaque producer identifier), occurredAt, server-assigned recordedAt and typed JSON object payload. The eventId MUST be a URL-safe path-segment value: non-empty, printable, without `/`, and without leading or trailing whitespace; URNs and UUID strings remain valid. The payload MUST be a JSON object; arrays, scalars and null are invalid before event-schema validation. Optional declarationId, references to existing objects, correlationId and causationId. No mandatory hierarchy membership. Context may reside wholly in the payload. A declaration reference, when supplied, MUST resolve and match the occurrence type and one currently supported version at acceptance. References do not imply containment. Retain event data independently of object deletion. Strict relationship cardinality constraints are deferred; payload schemas may constrain contextual fields.

### 2.1 Hierarchy mounting and object-centric discovery

A mount is a contextual relationship between an independently identifiable EventDeclaration and an existing object instance. It is not containment, composition, a copy of a declaration, or a new occurrence. A declaration MAY have no mounts or multiple mounts. An object MAY have zero or more declarations. These associations can identify a site, area, cell, equipment instance, or any other object instance; they do not identify the publisher.

For interoperability, servers advertising `capabilities.events.declarations=true` MUST support the following discovery behavior using the existing extension endpoint. The relationship pair for this extension is `HasEventDeclaration` (object to declaration) and `DeclaredAt` (declaration to object). These names identify the proposed extension relationships, not existing core i3X relationship types. The declaration's `references` exposes its authorized `DeclaredAt` edges using target object element IDs. The inverse is discoverable through the following filter; no change to the core object relationship endpoint or ObjectInstance schema is required.

- `GET /eventdeclarations?relatedElementId={objectElementId}` MUST return all authorized declarations directly mounted at that exact object, including effective inherited declarations. It MUST NOT return unrelated standalone declarations, type templates, or declarations mounted only on ancestors or descendants. Clients MUST NOT have to fetch the global declaration catalog to discover these mounts.
- Each effective inherited declaration MUST have a stable, distinct `elementId`, its `inheritedFrom` template ID, its `instanceElementId`, and a `DeclaredAt` reference to that instance. It MUST be discoverable before any occurrence has been published. A declaration inherited through an object type hierarchy is subject to the same rules. A template is not itself a mount at every instance.
- `GET /eventdeclarations?templateForTypeElementId={objectTypeElementId}` MUST discover authorized templates declared for that exact object type, not effective instances. Clients may navigate object type inheritance separately.
- `GET /eventdeclarations?declarationId={declarationId}` MUST select the same canonical declaration identity returned by either the global catalog or any mount. A mounted declaration remains a single catalog entity even when associated with multiple objects. Results MUST NOT duplicate a declaration within one response. Discovery selectors combine with AND; `status=active` excludes retired declarations. Without a status selector, retired declarations remain discoverable subject to authorization and the retention rules in section 2.
- Discovery MUST honor the deployment authorization policy in section 7 for both declarations and contextual associations. Under a restricted policy, an inaccessible mount MUST be omitted; exposed references and contextual identity fields MUST NOT disclose inaccessible objects or declarations. No authorized matches returns an empty result array; an implementation MAY return a nondisclosing authorization error for an inaccessible selector.
- The declaration ID, not the tree path or associated object ID, is the event stream selection identity. A client MAY use `{"filter":{"declarationIds":["mixer01-batch-completed"]}}` in historical queries and event registration requests. Moving or adding a mount MUST NOT change that declaration's identity or change existing declaration-ID subscriptions. Historical related-object filters retain acceptance-time association semantics (section 4). Mount discovery reflects the current model.

#### Client presentation guidance (non-normative for API conformance)

Hierarchical explorer clients SHOULD show authorized mounted declarations alongside associated object instances, for example:

```text
Hierarchy
  Production Cell
    Mixer 1
      Event Declarations
        Batch Completed
    Mixer 2
      Event Declarations
        Batch Completed
Events
  Declarations
    Batch Completed (Mixer 1)
    Batch Completed (Mixer 2)
```

The group label and tree layout are illustrative, not mandated. The same declaration may appear at several mounts and in the global catalog; each view SHOULD resolve to the same declaration details, supported versions, history query and subscription actions. Clients SHOULD use the declaration ID for those actions, not infer an event filter from the display path. Show templates with object type definitions and effective declarations with object instances. Clients SHOULD NOT automatically add historical event occurrences as ordinary object children; expose history on demand from the declaration. Clients MAY show retired declarations separately or omit them from active browsing while allowing authorized historical access. Standalone declarations remain discoverable in the global catalog. Mounts do not alter object composition, value retrieval, or normal object hierarchy traversal.

### 2.2 Event type versioning

Each EventType MUST have a positive integer `version` in the range 1 through 2147483647. Versions MUST increase monotonically for newly assigned revisions within the scope of an EventType's stable `elementId`; versions SHOULD begin at 1 and gaps are permitted. The pair (`elementId`, `version`) uniquely identifies an immutable revision within a server. Previously assigned versions MUST NOT be modified, reassigned, or reused. Catalog discovery and import of already assigned historical versions need not occur in numeric order.

Any change to the normative schema contract, including its effective inherited schema or pinned base type reference, MUST receive a new version. Multiple versions MAY remain available and supported for publication concurrently. Every occurrence MUST pin its exact EventType version, and servers MUST retain the immutable schema definitions needed to interpret retained occurrences.

Version numbers establish identity and revision order, not compatibility. Clients MUST NOT infer backward or forward compatibility from version numbers. Implementations MAY enforce independent compatibility policies; incompatible revisions under one EventType identity are permitted. A change to the fundamental semantic identity of an event SHOULD use a new EventType identifier. Clients that omit version selectors accept all accessible versions, including potentially incompatible future revisions; explicit selectors pin exact versions.

Servers mapping external schema identifiers to integer revisions MUST preserve the mapping for the lifetime of referenced revisions and MUST NOT renumber previously exposed revisions. This rule applies to event schema versions only; the extension version advertised in capabilities and core i3X object type versioning are unchanged.

Example publish request:

```json
{
  "eventId": "urn:uuid:6da54e7a-a045-4d62-a125-1c00ae7979f2",
  "eventType": {"elementId": "BatchCompleted", "version": 1},
  "source": "demo-scada",
  "occurredAt": "2026-11-28T20:12:00Z",
  "declarationId": "mixer01-batch-completed",
  "correlationId": "DEMO-WO-001",
  "payload": {"site": "DemoSite01", "cell": "Mixer01", "batchNumber": 9, "actualWeightLb": 2400, "disposition": "Accepted"}
}
```

## 3. API surface

All paths relative to /v1. Use i3X success/result envelope and responseDetail problem details on errors. SSE is the exception.

| Method | Path | Capability |
|---|---|---|
| GET | /eventtypes | Baseline |
| GET | /eventdeclarations | Optional |
| POST | /events/query | Baseline |
| GET | /events/{eventId} | Baseline |
| POST | /events | Optional publish |
| POST | /eventsubscriptions | Baseline |
| POST | /eventsubscriptions/list | Baseline |
| POST | /eventsubscriptions/register | Baseline |
| POST | /eventsubscriptions/unregister | Baseline |
| POST | /eventsubscriptions/acknowledge | Baseline |
| POST | /eventsubscriptions/sync | Baseline |
| POST | /eventsubscriptions/stream | Optional |
| POST | /eventsubscriptions/delete | Baseline |

Object-centric declaration discovery in section 2.1 is mandatory within the optional declarations capability; it is not a separate capability.

GET /info extends capabilities with an events object (see Capabilities schema). Its absence means unsupported. Baseline includes live sync, type discovery, history and individual retrieval; optional flags advertise declarations, publication, payload predicates, replay, resume and SSE. Retention policy and configuration are infrastructure concerns and are not advertised by this extension. Subscription expiration is implementation-defined; expiresAt MAY be provided. Unsupported features return 501. No core endpoints are redefined.

## 4. Filtering and historical query

Use one Filter structure for history and subscriptions. Values within each selector array are ORed; different selectors and predicates are ANDed. Omitted selectors impose no constraint; empty arrays match nothing. Namespace matches the event type namespace. Derived matching defaults false and applies to eventTypeIds (typeVersions selects exact versions). Related IDs match explicit references or the contextual object associations of the declaration as captured at event acceptance, not an inferred hierarchy. No automatic expansion to subtree descendants. Context in payload may be selected with optional predicates using JSON Pointer relative to the event envelope (restricted to /payload/...). Equality is JSON type-sensitive; ordering compares numbers or strings of the same type, strings ordered by Unicode code point. Missing fields do not match except exists=false. The in operator requires an array; exists requires boolean. Invalid operators or operand shapes return 422. No arbitrary expressions, joins, aggregates or temporal patterns.

```json
{"filter":{"eventTypeIds":["BatchCompleted"],"predicates":[{"path":"/payload/actualWeightLb","operator":"gt","value":2000}]},"timeBasis":"occurredAt","startTime":"2026-11-28T00:00:00Z","endTime":"2026-11-29T00:00:00Z","limit":100}
```

Time range is inclusive start, exclusive end; default basis occurredAt. Missing bounds are unbounded over retained history. Server establishes a fixed read snapshot on first page and returns snapshotCursor, representing the durable ingestion boundary. Sort by selected timestamp then eventId, ascending. Pagination repeats the same query with nextPageCursor; server MUST reject changes to query parameters (except limit). Expired snapshots return 410; no silent restart. Snapshot and pagination cursors are not consumption cursors and MUST NOT be accepted for subscription resume. A snapshot boundary alone does not establish that a consumer processed all preceding matching events. Historical results can exclude records older than retention; no promise of indefinite history. Each page MUST return historyCoverage: complete (coverage of a two-sided bounded time range is established at the snapshot), unknown (coverage cannot be established), or availableOnly (one or both bounds omitted; enumerate retained records). A known gap within a two-sided bounded range MUST return 410 HISTORY_UNAVAILABLE, including on later pages. A lost snapshot returns 410 SNAPSHOT_EXPIRED. Coverage is relative to matching authorized records durably accepted at the snapshot, not a guarantee that producers emitted every event. A later page MUST NOT upgrade an unknown coverage claim to complete; if coverage becomes unavailable, fail explicitly.

## 5. Publication

POST /events returns 200 with eventId, recordedAt and duplicate only after the event is durably accepted; volatile buffers are insufficient. Server validates type/version, payload and any supplied declaration. Identical retries return the original acceptance receipt with duplicate=true; conflicting reuse returns 409. Event IDs MUST NOT be intentionally reused for any different occurrence, even after retention expires; producers own this obligation. Duplicate detection is guaranteed at least while the accepted occurrence remains retained; servers SHOULD retain deduplication tombstones longer. Once both occurrence and tombstone are gone, retries may no longer be recognized. No indefinite deduplication guarantee is implied. Equality uses parsed JSON structural equality, excluding server-assigned fields. Uncertain responses may be retried with the same eventId. No update/delete occurrence endpoints; corrections are new events, optionally referencing the original through causationId. No guarantee that consumers have processed a published event.

## 6. Subscription lifecycle and reliability

A subscription is a persistent logical container for independent registrations, not an SSE connection. Create with clientId, optional displayName and zero or more initial registrations. Register and unregister add or remove individual registrations without changing the others. Each registration has a client-assigned ID unique within its subscription lifetime and owns its immutable filter, start boundary, issued delivery positions and acknowledged cursor. Replacing a filter requires a new registration and explicit start mode (live if omitted). IDs and state are scoped to the authenticated principal; guessing IDs grants no access. Unregister discards that registration's pending state, not retained events. Deleting a subscription removes all its registrations. A disconnect MUST NOT itself delete any of this state; servers MAY expire inactive subscriptions and MAY reconstruct pending deliveries from retained events rather than maintaining private queues. Resume cursors are scoped to a stable authorized stream and canonical filter, not the expired subscription ID. The server MUST reject filter mismatch with 409 CURSOR_FILTER_MISMATCH and authorized stream/scope mismatch with 409 CURSOR_SCOPE_MISMATCH (or a nondisclosing authorization error when needed). A changed authorization scope that invalidates coverage MUST NOT silently reuse a cursor. An earliestAvailable fallback cannot repair either mismatch. Canonicalization MUST ignore ordering and duplicates in selector arrays and predicate conjunctions, normalize omitted includeDerivedTypes to false and omitted predicates to an empty conjunction, preserve omitted versus empty selector arrays, and compare type-version pairs and predicate values by JSON structural equality (object member order ignored; array order preserved except for the set operand of in). Omitted version selectors mean all versions including future ones; an explicit version list is not equivalent. No general logical-equivalence solver is required. Cursors may expire independently of subscription state; clients cannot decode or compare them.

Registration retries: POST register with the same ID, canonical filter and normalized original start request MUST return the existing registration with its original start boundary and current acknowledged progress without resetting it. Normalize omitted start to live and omitted onHistoryGap to reject; timestamps compare by instant. Conflicting reuse MUST return 409 REGISTRATION_CONFLICT. Retired IDs MUST NOT be reused within the subscription lifetime (409 REGISTRATION_RETIRED). Initial registrations supplied at subscription creation follow the same ID rules; duplicate IDs in one create request are rejected atomically. Subscription creation itself is not made retry-idempotent by this rule.

Start modes per registration:
- live (default): strictly after the captured activation boundary.
- replay (optional): recordedFrom inclusive, then transition to live without gaps.
- resume (optional): strictly after an opaque cursor with compatible filter and scope. Cursors may encode multiple partitions; no global chronological ordering is required.

Replay/resume default to rejection (410) if history is unavailable. A caller MAY explicitly set onHistoryGap=earliestAvailable to start at the earliest available position; the registration response MUST report historyGapAccepted=true if recovery skipped unavailable history. Scope/filter mismatches are never repaired by this option. When retention overtakes active progress, report a registration-specific gap and halt that registration until explicitly removed or replaced; other registrations continue.

Create a subscription:

```json
{"clientId":"production-accounting","registrations":[{"registrationId":"batch-completed","filter":{"eventTypeIds":["BatchCompleted"]},"start":{"mode":"replay","recordedFrom":"2026-11-28T18:00:00Z"}}]}
```

Add another independently positioned registration using POST /eventsubscriptions/register:

```json
{"clientId":"production-accounting","subscriptionId":"sub-1","registration":{"registrationId":"material-consumed","filter":{"eventTypeIds":["MaterialConsumed"]},"start":{"mode":"live"}}}
```

Sync returns registration batches, each with deliveries and checkpointCursor or a registration-specific error. Every delivery contains event, registrationId and cursor. Overlapping registrations MAY deliver the same event; each matching registration MUST be independently recoverable and acknowledged. Cursors are opaque and cannot be compared by clients. Acknowledgment is cumulative within one registration; it MUST cover only issued positions after all earlier matching deliveries are safely handled. Empty batches MAY advance across nonmatching events. Repeated/stale acknowledgments MUST NOT move progress backward. Clients MUST NOT acknowledge unprocessed matching events unless responsibility has been durably transferred (e.g. stored in their own dead-letter queue). Unknown event versions are a consumer responsibility; no server-side negative acknowledgments, per-event retries or dead-letter management. Consumers should deduplicate by eventId where their business effect is shared. Never coalesce or silently skip matching events; at-least-once recovery applies while retained coverage and authorization remain valid. Exactly-once effects are not promised.

Acknowledgment can be included in sync or sent independently to POST /eventsubscriptions/acknowledge (provisional separate endpoint to permit acknowledgments during an active SSE stream):

```json
{"clientId":"production-accounting","subscriptionId":"sub-1","acknowledgments":[{"registrationId":"reg-1","cursor":"opaque-issued-cursor"}]}
```

Acknowledgment arrays MUST be validated before any entry is applied. Only one delivery operation (sync or SSE) per subscription may be active; conflicting delivery requests return 409. Registration mutation and acknowledgments MAY occur while streaming; server MUST serialize mutations with dispatch, and the client MUST tolerate in-flight deliveries for a removed registration without acknowledging them. New registrations become eligible for dispatch without reconnecting. Scheduling SHOULD avoid starvation.

Optional SSE multiplexes registrations on one connection. event: industrial-event, data: JSON Delivery; SSE id is not a cross-registration checkpoint and MUST NOT be used as a single resume position. Reconnect from each registration's acknowledged cursor; duplicates are possible. A registration gap is signaled with event: retention-gap and JSON containing registrationId and Error, without closing healthy registrations. Authentication loss or transport failure may close the stream. Optional checkpoint frames (event: checkpoint, data: JSON Checkpoint containing registrationId and cursor) MAY report progress across nonmatching events without fabricating an occurrence. They use the same cumulative acknowledgment rules as sync checkpoints. Consumers MUST handle this frame when streaming is supported; emission frequency is implementation-defined. No receipt or socket write implies acknowledgment.

Manual history plus live: register live first, then query history while buffering live deliveries; deduplicate overlap by eventId. This is gap-free only when history snapshot includes the activation boundary and history covers all desired retained records (use recordedAt for ingestion-boundary backfills). Replay is preferred where supported. Snapshot cursors MUST NOT be reused as consumption cursors.

## 7. Security and error handling

Event endpoints inherit the i3X 1.0 production transport and authentication requirements; /info remains public. A deployment MAY grant authenticated principals uniform access to event operations and data. Where the deployment defines narrower permissions, the server MUST enforce them for discovery, exposed declaration mounts and references, publication, retrieval, historical queries, and subscription delivery. Subsequent deliveries MUST honor changes to access. Apply access control before returning event content or references; do not leak unauthorized existence via cursors or errors. Subscription ownership and cursor-scope requirements apply under either policy. Authentication loss MUST NOT permit further delivery. The authentication mechanism is deployment-specific. Use 400 malformed, 401 unauthenticated, 403 forbidden, 404 unknown/inaccessible resource, 409 conflict, 410 retention/snapshot gap, 422 invalid schema/filter, 429 throttled, 501 optional feature absent, 503 temporary failure. Error envelope contains success=false and responseDetail with title/status/detail and mandatory machine-readable code. Servers MUST report known unavailable history rather than silently truncating requested ranges; if completeness cannot be established, report history coverage unknown rather than asserting completeness. Unbounded ordinary queries enumerate available retained history. Policy definitions remain implementation-specific.

Core error codes are stable and map to HTTP status as follows:

- 400: INVALID_REQUEST
- 401: UNAUTHENTICATED
- 403: FORBIDDEN
- 404: NOT_FOUND
- 409: REGISTRATION_CONFLICT, EVENT_ID_CONFLICT, CURSOR_SCOPE_MISMATCH, CURSOR_FILTER_MISMATCH, DELIVERY_CONFLICT, QUERY_CURSOR_MISMATCH, REGISTRATION_RETIRED
- 410: HISTORY_UNAVAILABLE, CURSOR_EXPIRED, SNAPSHOT_EXPIRED
- 422: INVALID_SCHEMA, INVALID_FILTER, INVALID_CURSOR, INVALID_ACKNOWLEDGMENT, INVALID_DECLARATION, INVALID_EVENT_TYPE
- 429: RATE_LIMITED
- 500: INTERNAL_ERROR
- 501: CAPABILITY_UNSUPPORTED
- 503: TEMPORARILY_UNAVAILABLE

Additional implementation-specific codes MAY be defined; clients MUST tolerate unknown codes and use the HTTP status as fallback. Registration-specific errors embedded in sync/SSE carry their corresponding status in responseDetail.

## 8. Proposed conformance scenarios

1. Discover all type versions; verify inherited schema constraints and abstract type rejection.
2. Publish and retrieve event without any hierarchy association.
3. Discover effective inherited declarations on a mixer; validate declaration matching.
4. Reject invalid payload; retry identical publication without duplicate; reject conflicting identity.
5. Simulate crash after acknowledgment response loss; ensure accepted event remains durable.
6. Query stable pages while events arrive, including late occurrence timestamps.
7. Test live activation, replay-to-live transition and cursor resume across disconnects, including multiple backend partitions.
8. Crash before sync acknowledgment; verify redelivery. Test expired cursor and retention gap explicitly.
9. Verify optional capability errors and filtering parity between query and subscription. Under both uniform and restricted authenticated access, verify subscription ownership and cursor isolation between principals, including cross-principal resume rejection when resume is advertised. Under restricted access, additionally verify omission of inaccessible mounts and references, enforcement on each operation, and revocation during a running subscription.
10. Verify existing i3X endpoints and clients are unaffected.

## 9. Additional acceptance scenarios

- Add a second registration during live SSE, replay one while the other is live, and unregister without changing the other cursor.
- Roll a declaration from V1 to V1/V2 to V2; verify stable identity, exact event version, historical schema retrieval and pinned versus all-version registrations.
- Receive unknown V2 between V1 events; store it durably in consumer-owned quarantine before cumulatively acknowledging, or leave progress unacknowledged.
- Retire equipment and declaration; preserve retained events, reject new publication and continue existing registration delivery of retained data.
- Disconnect, reconnect, expire subscription and resume from saved cursor; test reject and explicit earliest-available recovery independently.
- Verify standalone and multiple-context declarations, inherited stable IDs and authorization, including changes while streaming.
- Verify exact object-centric lookup, template-only lookup, stable identity across mounts and catalog, no duplicate rows or implicit descendant expansion, discovery before publication, active/retired selection, and query/subscription by mounted declaration ID (section 2.1).

## 10. Open decisions and limitations

This is an unofficial working contract. Provisional implementation choices not yet explicitly approved: separate acknowledge endpoint, registration-specific batch/error envelope and SSE gap frame, atomic acknowledgment arrays, immutable acceptance-time declaration context for historical filters, single inheritance, no declaration overrides, and one concurrent delivery operation per subscription. The extension relationship pair HasEventDeclaration / DeclaredAt is defined for draft interoperability; final standard naming remains subject to working-group review. Catalog pagination, external references, strict relationship cardinality, subscription-create retry idempotency, and CloudEvents mapping need further design. The YAML describes extension endpoints only, not a merged or validated core i3X spec. No implementation-level conformance, SDK generation or compatibility testing has been performed.

## 11. Revision 0.4 acceptance additions

- Retry a registration after response loss; preserve start and current acknowledgment. Reject changed request and retired ID reuse.
- Resume across subscriptions with canonical-equivalent filters; reject broader or narrower filters, changed version selection, changed authorized scope, and historical snapshot tokens.
- Verify known bounded history gaps return 410; unknown coverage is explicit; unbounded queries advertise availableOnly.
- Verify durable publication retries during the retained/tombstone window and never intentionally reuse IDs after expiry.
- Verify SSE checkpoint frames advance only after earlier matching deliveries are handled; no synthetic event and no implicit ack.
- Verify stable machine-readable errors for all defined failures, including optional feature absence.

## 12. Hierarchy mounting clarification (2026-11-30)

This amendment clarifies existing v0.4 fields and endpoint selectors without adding a new endpoint or changing the API schema shape. Object-centric declaration discovery is mandatory when the optional declarations capability is advertised. Client hierarchy rendering is recommended, not an API conformance requirement. See section 2.1.

## 13. Versioning and authorization amendment (2026-11-30)

Event schema revisions now use positive monotonic integers (section 2.2); SemVer strings and opaque identifiers are not valid event revision values. Test acceptance of integer revisions, including gaps, and rejection of strings, nonintegral values, booleans, zero, negative and out-of-range numbers. Verify monotonic assignment, immutability, exact inherited base references, historical resolution, and pinned versus all-version selection across both compatible and incompatible revisions. Verify that uniform authenticated access is a valid deployment policy without weakening ownership or cursor isolation; restricted deployments additionally test inaccessible mounts and references and revocation during delivery. These are draft wire-contract changes; previous string-version implementations require migration and revalidation.

## References

- CESMII i3X 1.0 repository: https://github.com/cesmii/i3X/tree/1.0
- i3X 1.0 implementation guide: https://github.com/cesmii/i3X/blob/1.0/spec/IMPLEMENTATION_GUIDE.md
- JSON Schema 2020-12: https://json-schema.org/draft/2020-12
- RFC 9457: https://www.rfc-editor.org/rfc/rfc9457
