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
- [x] Industrial Events contract suite: 64 passed, including formal OpenAPI 3.1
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

- [x] Add wire/domain models without changing the v0.4 contract.
- [x] Add a fixture/config catalog loader; type administration remains outside the
  normative HTTP API.
- [x] Validate semantic versions, JSON Schema 2020-12, immutable effective schemas,
  single inheritance, base constraints, and cycle rejection.
- [x] Materialize stable standalone, template, and inherited declaration identities.
- [x] Implement event type and declaration discovery with explicit principal/scope
  authorization boundaries. The development adapter is intentionally non-production.
- [x] Implement transaction-gated, idempotent publication and exact occurrence
  retrieval.
- [x] Add deterministic two-session tests proving a later publisher cannot commit
  or become consumable ahead of an earlier allocated position.
- [x] Test rollback, response-loss retry, restart durability, V1/V2 payload validation,
  abstract type rejection, declaration retirement, and conflicting event IDs.
- [x] Test a declaration transition from V1/V2 to V2 while preserving the retained
  V1 occurrence and exact schema identity.
- [x] Keep `capabilities.events` absent because history and subscription baseline
  operations are not implemented; optional flags are not exposed prematurely.

### Phase 3 — historical queries

- [x] Implement one canonical filter validator/evaluator shared with subscriptions.
- [x] Add opaque random snapshot/page token persistence with purpose, stream, scope,
  canonical query, high-water position, sort key, and expiry metadata.
- [x] Implement occurred/recorded time bases, half-open bounds, exact ordering, and
  keyset pagination over a fixed ingestion boundary.
- [x] Implement explicit coverage reporting. Open-ended queries return
  `availableOnly`; bounded queries return `unknown` because no import provenance
  establishes `complete`. Trimming remains disabled, so the provider cannot create
  a known retained-history gap; expired snapshots fail without silent restart.
- [x] Test late occurrence timestamps, concurrent publication, cursor mismatch,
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

## Latest validation

Phase 3 validation on 2026-11-29:

- Demo server with live PostgreSQL: 77 passed, 1 pre-existing SSE harness skip.
- Industrial Events contract: 64 passed, including formal OpenAPI validation;
  10 live baseline/subscription scenarios remain skipped until Phase 4 is complete
  and the events capability can be advertised honestly.
- Fresh PostgreSQL 16.16 database: migrations 001 and 002 applied automatically;
  the event log, token registry, and three Phase 3 indexes were verified.
- Core conformance-suite self-test: all eight reference scenarios passed.
- Core i3X conformance against the demo: 55 passed, 0 failed, 3 skipped,
  2 expected development advisories; verdict **1.0 Compatible**.

## Contract inconsistencies and unresolved ambiguities

Formal OpenAPI validation and local-reference checks pass. The following are
semantic issues; none was silently resolved in Phase 1.

Resolved 2026-11-29: event occurrence payloads are restricted to JSON objects.
Arrays, scalars, and `null` are rejected before schema validation. This intentionally
narrows event payloads relative to the general i3X 1.0 Object value domain and agrees
with the existing v0.4 OpenAPI shape.

Resolved 2026-11-29: event schemas use object-form JSON Schema documents; boolean
schemas are unsupported. Event IDs are URL-safe path-segment values: non-empty,
printable, without `/`, and without leading or trailing whitespace. URNs and UUIDs
remain valid.

Resolved 2026-11-29: historical snapshot and page cursors are unguessable opaque
random tokens backed by the PostgreSQL token registry. Their lifetime is an
infrastructure setting (`snapshot_ttl_seconds`, default 300 seconds); expiry returns
410 `SNAPSHOT_EXPIRED`. Query identity excludes only `limit` and binds the canonical
filter, time basis, bounds, stream, principal, and authorization scope.

| Topic | Evidence | Proposed resolution / gate |
|---|---|---|
| Semantic versions | RFC §2 relies on major versions for breaking changes; OpenAPI accepts any non-empty version string. | Enforce Semantic Versioning as catalog semantics only if the working group confirms it is normative rather than advisory. |
| Version prefix in the demo | RFC/OpenAPI agree that paths are relative to `/v1`; the official demo currently exposes routes at its ASGI root and relies on deployment/base-path handling. | Add extension routes exactly alongside core routes and document the deployment prefix. Do not mount a second app or change existing core URLs in this branch. |
| Future replay timestamps | The provider blueprint explicitly notes that a position alone cannot preserve a future `recordedFrom` guard across recreated registrations. | Resolve before Phase 4: retain the lower-bound guard in cursor claims/state, or define and map explicit rejection. Never silently turn it into live mode. |
| Principal and scope identity | RFC §7 requires independent authorization and scope-bound cursors; the demo has no production authentication adapter and accepts anonymous development requests. | Define a stable auth adapter and explicit local-test principal before event endpoints or resume are advertised. Production conformance cannot be claimed in anonymous mode. |
| Historical completeness provenance | RFC §4 requires explicit coverage and known-gap failures. Migration 001 tracks a position prefix but not imported time-range provenance. | With trimming disabled, report open ranges as `availableOnly`; report bounded coverage `unknown` unless fixture/import provenance proves completeness. Add retention evidence before claiming `complete` generally. |
| Cursor-token cleanup | RFC allows cursor expiry but does not prescribe registry cleanup. Historical expiry is now configurable, but automatic deletion is not implemented. | Add bounded cleanup with Phase 4 consumption-token rules. Never delete evidence still required for idempotent acknowledgment. |

Other provisional items already called out by RFC §10—relationship names, separate
acknowledge endpoint, registration batch/error shape, atomic acknowledgment arrays,
single delivery lease, catalog pagination, subscription-create idempotency, external
references, cardinality, and CloudEvents mapping—remain unchanged pending approval.
