# Industrial Events implementation status

Updated: 2026-11-29

Target contract: unofficial v0.4.0

Implementation branch: `feature/industrial-events`

This file is the development checklist, validation record, implementation plan,
and specification-ambiguity log. Capability claims remain controlled by `/info`;
completing a checklist item alone does not establish conformance.

## Baseline validation

The pre-implementation branch head was `95d9ef1`.

- [x] RFC v0.4, OpenAPI v0.4, PostgreSQL migration, provider blueprint,
  semantic checks, conformance starter, demo architecture, and i3X 1.0
  implementation guide reviewed.
- [x] Industrial Events semantic model: 6 passed.
- [x] Industrial Events contract suite: 59 passed, including formal OpenAPI 3.1
  validation; 10 live tests skipped because no event HTTP implementation existed.
- [x] Core conformance-suite self-test: all eight reference scenarios passed.
- [x] Demo server unit baseline: 17 passed, 1 known SSE harness skip.
- [x] Core i3X conformance against the running demo: 55 passed, 0 failed,
  3 skipped, 2 development advisories (plain HTTP and no authentication).
  Verdict: **1.0 Compatible** because historical writes are intentionally not
  advertised.
- [x] `001_initial.sql` executed with `ON_ERROR_STOP` against PostgreSQL 16.16;
  all 10 expected tables and the stream-head singleton were created.

## Development checklist

### Phase 1 — foundation

- [x] Add the upstream `cesmii/i3X` 1.0 reference remote and preserve the feature
  branch as the only working branch.
- [x] Add a backend-neutral event provider interface separate from object data
  sources.
- [x] Add an independently configurable PostgreSQL provider and FastAPI startup/
  shutdown integration.
- [x] Keep the extension disabled by default and database configuration indirect
  through an environment-variable name.
- [x] Extend `/info` response modeling while omitting the events object until the
  entire mandatory baseline is implemented.
- [x] Add a pinned PostgreSQL 16 Compose environment with durable settings and
  automatic initial migration.
- [x] Exercise provider and application lifecycle against the real migrated
  database on Windows.
- [x] Preserve core unit and conformance behavior after integration.

### Phase 2 — catalog and persistence

- [ ] Add wire/domain models without changing the v0.4 contract.
- [ ] Add a fixture/config catalog loader; type administration remains outside the
  normative HTTP API.
- [ ] Validate semantic versions, JSON Schema 2020-12, immutable effective schemas,
  single inheritance, base constraints, and cycle rejection.
- [ ] Materialize stable standalone, template, and inherited declaration identities.
- [ ] Implement event type and declaration discovery with authorization hooks.
- [ ] Implement transaction-gated, idempotent publication and exact occurrence
  retrieval.
- [ ] Add deterministic two-session tests proving a later publisher cannot commit
  or become consumable ahead of an earlier allocated position.
- [ ] Test rollback, response loss, restart durability, V1/V2 payload validation,
  abstract type rejection, declaration retirement, and conflicting event IDs.
- [ ] Advertise optional `publish` or `declarations` only after their endpoints pass
  live contract tests; continue omitting the events object until baseline completion.

### Phase 3 — historical queries

- [ ] Implement one canonical filter validator/evaluator shared with subscriptions.
- [ ] Add opaque random snapshot/page token persistence with purpose, stream, scope,
  canonical query, high-water position, sort key, and expiry metadata.
- [ ] Implement occurred/recorded time bases, half-open bounds, exact ordering, and
  keyset pagination over a fixed ingestion boundary.
- [ ] Implement explicit `complete`, `unknown`, and `availableOnly` coverage and
  fail known gaps or lost snapshots without silent restart.
- [ ] Test late occurrence timestamps, concurrent publication, cursor mismatch,
  snapshot expiry, and predicate/filter parity.

### Phase 4 — reliable subscriptions

- [ ] Add persistent subscription and registration lifecycle with immutable filters,
  retired registration IDs, and atomic initial registrations.
- [ ] Add stream/scope/filter-bound consumption cursor registry independent of
  subscription lifetime.
- [ ] Implement live, replay, and resume starts plus explicit history-gap policy.
- [ ] Implement bounded fair scans, persisted issued positions, at-least-once sync,
  and atomic cumulative acknowledgment.
- [ ] Enforce one delivery operation per subscription and registration-specific
  retention gaps.
- [ ] Add optional SSE multiplexing, industrial-event/checkpoint/gap frames,
  dynamic registration, reconnection, and polling fallback to LISTEN/NOTIFY.
- [ ] Test crash/redelivery, fabricated and stale acknowledgments, concurrent
  delivery, scope changes, retention gaps, and multi-registration independence.

### Phase 5 — validation and demonstration

- [ ] Run the complete upstream i3X suite with no regressions.
- [ ] Run all live Industrial Events scenarios and record passes separately from
  skips.
- [ ] Add restart, concurrency, durability, retention, authorization, and fault-
  injection harnesses.
- [ ] Document TLS/auth integration, deployment, migrations, backup/restore, and
  operational retention responsibilities.
- [ ] Provide a synthetic manufacturing fixture and reproducible end-to-end demo.
- [ ] Advertise the baseline events object and only the verified optional flags.

## Contract inconsistencies and unresolved ambiguities

Formal OpenAPI validation and local-reference checks pass. The following are
semantic issues; none was silently resolved in Phase 1.

| Topic | Evidence | Proposed resolution / gate |
|---|---|---|
| Payload JSON domain | RFC §2 calls the payload typed and schema-validated but does not restrict its JSON kind. OpenAPI `PublishEvent.payload` and `Event.payload` require an object. | Decide before Phase 2 publication whether object payloads are normative. The implementation will not broaden or narrow the wire contract without approval. |
| Boolean JSON Schemas | RFC §2 names JSON Schema draft 2020-12, which permits boolean schemas. OpenAPI `EventType.schema` requires an object. | Either state that event schemas must use object-form JSON Schemas or change the OpenAPI schema to allow booleans before catalog validation is finalized. |
| Event identifier in a path | RFC makes `eventId` an opaque server-wide unique string. OpenAPI only requires a non-empty string, but `GET /events/{eventId}` is ambiguous for identifiers containing `/` after URL decoding/routing. | Constrain event IDs to a path-safe representation or define canonical percent-encoding and routing behavior before Phase 2 retrieval. |
| Semantic versions | RFC §2 relies on major versions for breaking changes; OpenAPI accepts any non-empty version string. | Enforce Semantic Versioning as catalog semantics only if the working group confirms it is normative rather than advisory. |
| Version prefix in the demo | RFC/OpenAPI agree that paths are relative to `/v1`; the official demo currently exposes routes at its ASGI root and relies on deployment/base-path handling. | Add extension routes exactly alongside core routes and document the deployment prefix. Do not mount a second app or change existing core URLs in this branch. |
| Future replay timestamps | The provider blueprint explicitly notes that a position alone cannot preserve a future `recordedFrom` guard across recreated registrations. | Resolve before Phase 4: retain the lower-bound guard in cursor claims/state, or define and map explicit rejection. Never silently turn it into live mode. |
| Principal and scope identity | RFC §7 requires independent authorization and scope-bound cursors; the demo has no production authentication adapter and accepts anonymous development requests. | Define a stable auth adapter and explicit local-test principal before event endpoints or resume are advertised. Production conformance cannot be claimed in anonymous mode. |
| Historical completeness provenance | RFC §4 requires explicit coverage and known-gap failures. Migration 001 tracks a position prefix but not imported time-range provenance. | With trimming disabled, report open ranges as `availableOnly`; report bounded coverage `unknown` unless fixture/import provenance proves completeness. Add retention evidence before claiming `complete` generally. |
| Cursor/token expiry and cleanup | RFC allows cursor expiry but does not set a lifetime; the blueprint leaves issued-token cleanup unresolved. | Make expiry an infrastructure setting, persist purpose-specific tokens, and document the promise before implementing cleanup. Never delete evidence still required for idempotent acknowledgment. |

Other provisional items already called out by RFC §10—relationship names, separate
acknowledge endpoint, registration batch/error shape, atomic acknowledgment arrays,
single delivery lease, catalog pagination, subscription-create idempotency, external
references, cardinality, and CloudEvents mapping—remain unchanged pending approval.
