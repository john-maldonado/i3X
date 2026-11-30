# Industrial Events implementation status

Updated: 2026-11-30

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
- [ ] Replace legacy semantic version validation with positive monotonic integer revisions (section 2.2); revalidate JSON Schema 2020-12, immutable effective schemas,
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
- [x] Keep `capabilities.events` absent through Phase 3 while the mandatory
  subscription baseline was incomplete; enable it only after Phase 4 verification.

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

- [x] Add persistent subscription and registration lifecycle with immutable filters,
  retired registration IDs, and atomic initial registrations.
- [x] Add stream/scope/filter-bound consumption cursor registry independent of
  subscription lifetime.
- [x] Implement live, replay, and resume starts plus explicit history-gap policy.
- [x] Implement bounded fair scans, persisted issued positions, at-least-once sync,
  and atomic cumulative acknowledgment.
- [x] Enforce one delivery operation per subscription and registration-specific
  retention gaps.
- [x] Add optional SSE multiplexing, industrial-event/checkpoint/gap frames,
  dynamic registration, reconnection, and a periodic polling correctness path.
  PostgreSQL LISTEN/NOTIFY remains an optional future latency optimization.
- [x] Test restart/redelivery, fabricated and stale acknowledgments, concurrent
  delivery, scope changes, retention gaps, and multi-registration independence.

### Phase 5 — validation and demonstration

- [x] Run the complete upstream i3X suite with no regressions.
- [x] Run all live Industrial Events scenarios and record passes separately from
  skips.
- [x] Add restart, concurrency, durability, retention, authorization, and fault-
  injection harnesses.
- [x] Document TLS/auth integration, deployment, migrations, backup/restore, and
  operational retention responsibilities.
- [x] Provide a synthetic manufacturing fixture and reproducible end-to-end demo.
- [x] Advertise the baseline events object and only the verified optional flags.

## Latest validation

Phase 4 validation on 2026-11-29:

- Demo server with live PostgreSQL: 87 passed; one pre-existing core SSE harness
  and the explicitly opt-in Docker restart test skipped in the ordinary run.
- Docker restart fault injection: 1 passed; the retained occurrence and
  unacknowledged delivery both survived a real PostgreSQL container restart.
- Industrial Events contract: 64 passed, including formal OpenAPI validation;
  all 10 live Industrial Events scenarios passed against FastAPI and PostgreSQL.
- Fresh PostgreSQL 16.16 database: migrations 001, 002, and 003 applied
  automatically; durable subscription/cursor columns were verified.
- Core conformance-suite self-test: all eight reference scenarios passed.
- Core i3X conformance against the demo: 55 passed, 0 failed, 3 skipped,
  2 expected development advisories; verdict **1.0 Compatible**.
- Synthetic manufacturing demonstration: 3 published, 3 delivered and
  acknowledged, 2 matched the weight predicate, and all 3 replayed.
- Real-socket SSE smoke: checkpoint and industrial-event frames flushed without
  gzip buffering, and the delivery lease released after disconnect.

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

Resolved 2026-11-29: replay requests whose `recordedFrom` is in the future retain
that lower-bound guard in registration state and every issued consumption cursor
until an accepted event reaches it. Provider restart and resume on a new subscription
preserve the guard; the request is never silently converted to ordinary live mode.

| Topic | Evidence | Proposed resolution / gate |
|---|---|---|
| Schema versions | Owner decision 2026-11-30: positive monotonic integers; compatibility independent of revision numbering. | RFC/OpenAPI/conformance starter amended; provider, catalog, persistence and demo migration/revalidation pending. |
| Version prefix in the demo | RFC/OpenAPI agree that paths are relative to `/v1`; the official demo currently exposes routes at its ASGI root and relies on deployment/base-path handling. | Add extension routes exactly alongside core routes and document the deployment prefix. Do not mount a second app or change existing core URLs in this branch. |
| Principal and scope identity | Owner decision 2026-11-30: uniform authenticated access permitted; configured restrictions mandatory; ownership and cursor isolation mandatory either way. | Stable production authentication adapter and two-principal verification still required; restricted policy tests must cover mount omission and live revocation. Anonymous development is not production conformance. |
| Historical completeness provenance | RFC §4 requires explicit coverage and known-gap failures. Migration 001 tracks a position prefix but not imported time-range provenance. | With trimming disabled, report open ranges as `availableOnly`; report bounded coverage `unknown` unless fixture/import provenance proves completeness. Add retention evidence before claiming `complete` generally. |
| Cursor-token cleanup | RFC allows cursor expiry but does not prescribe registry cleanup. Historical expiry is configurable; consumption cursors and issued ACK evidence currently remain durable. | Define an operational cleanup horizon that preserves resume and stale ACK guarantees before adding automatic deletion. |

Other provisional items already called out by RFC §10—relationship names, separate
acknowledge endpoint, registration batch/error shape, atomic acknowledgment arrays,
single delivery lease, catalog pagination, subscription-create idempotency, external
references, cardinality, and CloudEvents mapping—remain unchanged pending approval.

## Pending implementation after owner amendment (2026-11-30)

- [ ] Align event wire models, PostgreSQL schema and foreign keys, catalog loader, fixture data, provider filters and query parsing, SDK/explorer, and documentation with integer event revisions (1..2147483647). Preserve string capability version and core object versions.
- [ ] Define a deterministic per-type legacy revision mapping before migration; rewrite all schema references, declarations, base types, occurrence envelopes and persisted filter/cursor state consistently. If continuity cannot be guaranteed, explicitly invalidate affected tokens; never silently resume a changed scope/filter. Do not modify accepted occurrence semantics or silently coerce invalid wire values.
- [ ] Enforce immutable monotonic revision assignment (gaps permitted), exact pinned inheritance, historical resolution and no compatibility inference; test breaking and compatible revisions.
- [ ] Implement/verify uniform and restricted authenticated policy behavior per RFC sections 2.1 and 7. Prove subscription ownership and cross-principal cursor isolation under both; prove inaccessible mount/reference omission and running delivery revocation under restricted policy.
- [ ] Run amended contract, live, PostgreSQL, explorer and upstream core regression suites. Earlier pass counts apply to the previous draft and must not be treated as verification of this amendment.
