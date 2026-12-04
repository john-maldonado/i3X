# Industrial Events implementation status

Updated: 2026-12-02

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
- [x] Enforce positive monotonic integer revisions (section 2.2), JSON Schema 2020-12, immutable effective schemas,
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

## Pre-amendment validation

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
| Schema versions | Owner decision 2026-11-30: positive monotonic integers; compatibility independent of revision numbering. | Adopted throughout provider, PostgreSQL, SDK and Explorer. The integer identifies an exact revision. |
| Version prefix in the demo | RFC/OpenAPI agree that paths are relative to `/v1`; the official demo currently exposes routes at its ASGI root and relies on deployment/base-path handling. | Add extension routes exactly alongside core routes and document the deployment prefix. Do not mount a second app or change existing core URLs in this branch. |
| Principal and scope identity | Owner decision 2026-11-30: uniform authenticated access permitted; configured restrictions mandatory; ownership and cursor isolation mandatory either way. | Tested two principals, authenticated HTTPS, independent operation grants, mount filtering, revocation during SSE and unacknowledged redelivery. Production supplies its credential verifier. |
| Historical completeness provenance | RFC §4 requires explicit coverage and known-gap failures. Receipts and migration 007 preserve evidence of matching losses after a prefix trim. | Proven gaps return 410 on initial and continued pages. Open ranges report availableOnly and bounded ranges without proof of completeness report unknown. |
| Cursor-token cleanup | RFC allows cursor expiry but does not prescribe registry cleanup. Historical expiry is configurable; consumption cursors and issued ACK evidence currently remain durable. | Define an operational cleanup horizon that preserves resume and stale ACK guarantees before adding automatic deletion. |

Other provisional items already called out by RFC §10—relationship names, separate
acknowledge endpoint, registration batch/error shape, atomic acknowledgment arrays,
single delivery lease, catalog pagination, subscription-create idempotency, external
references, cardinality, and CloudEvents mapping—remain unchanged pending approval.

## Approved amendment implementation and verification

Specification commit `ad95c1b476dccc42e55800e50266a256b958b61a`. All results below
were obtained after integration. Tests used isolated synthetic data and PostgreSQL 16.16.
Server runtime `b306823`, Python SDK `68bca8e` and Explorer `f2f23a2` were tested together.

- [x] Implement strict int32 event revisions across catalog, HTTP, SQL, SDK and Explorer.
  Versions are per-type, monotonic on assignment and immutable. Trusted historical
  imports may arrive out of order. The core object version and extension capability
  version keep their 1.0 wire conventions.
- [x] Migrate legacy labels with a persistent per-type mapping, including same-major
  labels, exact base pins, receipt envelopes, declaration support, stored filters,
  hashes and issued positions. Reconstructible consumption cursors remain usable.
  Legacy page/snapshot tokens and unprovable consumption cursors explicitly expire.
  A pin whose schema never existed requires re-registration and an explicit start.
- [x] Derive inherited declarations from browseable instances and type ancestry
  before publication. Keep historical identity across move, rename, restart and
  multiple mounts. Include object type templates and the standalone catalog.
- [x] Authenticate through a deployment adapter and enforce uniform or restricted
  event policy. Test isolated owners, filtered mount and contextual references,
  revocation of a running stream and scope changes on resume.
- [x] Fix checkpoint ACK visibility, simultaneous stream/sync controls, typed JSON
  duplicate detection, local schema references, SSE OpenAPI and known history gaps.

| Check | Passed | Failed | Skipped |
|---|---:|---:|---:|
| Draft contract, examples and formal OpenAPI | 81 | 0 | 0 |
| Live event conformance over HTTPS with two authenticated principals | 14 | 0 | 0 |
| FastAPI and PostgreSQL, including migration, real restart and restricted-policy driver | 114 | 0 | 1 |
| Python SDK including authenticated live test | 179 | 0 | 0 |
| Explorer including authenticated live test | 784 | 0 | 0 |
| Official core suite against unchanged upstream `9ffc352` | 54 | 0 | 4 |
| Same core suite against fork with events disabled | 54 | 0 | 4 |
| Same core suite against fork with events enabled | 55 | 0 | 3 |

The single FastAPI skip is the existing in-process core SSE test. Real TCP tests
exercised event SSE, checkpoint ACKs, replay, ownership and revocation. The three
core comparisons each returned **1.0 Compatible** and two development advisories
for anonymous HTTP. The authenticated test used TLS with a temporary trusted test
certificate, checked that unauthenticated object reads return 401 and that
`/info` remains public. The served OpenAPI passed validation with all 13
extension operations and the SSE response media type. Explorer type checking and
lint passed. The manufacturing walkthrough published three synthetic occurrences,
received all three live and received all three again on a new replay registration.
Operator-integrated identity providers are a deployment responsibility.

See [migration, retention and rollback](../../../demo/server/event_sources/OPERATIONS.md)
and [authentication configuration](../../../demo/server/event_sources/AUTHORIZATION.md).
Before upgrading an existing installation, restore a backup to staging, export
the revision map for producers/consumers, and coordinate client and server cutover.
Migration 005 changes the event wire representation while both revisions advertise
`0.4.0`. There are no new normative decisions requested from the owner.

## Combined conformance runner, build 7

- [x] Added an opt-in Industrial Events v0.4.0 profile to the fork's core CLI, web UI and downloadable JSON report.
- [x] Verified separate outcomes for an absent extension, an omitted capability, a failed requirement and an applicable check lacking credentials, writes or fixture injection.
- [x] Exercised the profile through the CLI and web service on a disposable PostgreSQL 16.16 fixture over trusted HTTPS. The two fixture principals had uniform authenticated access.

| Run | Passed | Failed | Omitted or skipped | Unverified |
|---|---:|---:|---:|---:|
| Core i3X 1.0 in the final two-principal CLI run | 57 | 0 | 3 | 0 |
| Portable event profile with event writes and two principals | 15 | 0 | 0 | 0 |
| Portable event profile with event writes and one principal | 13 | 0 | 0 | 2 |
| Portable event profile with event writes disabled | 4 | 0 | 0 | 11 |
| Independent Python OpenAPI/contract and live event suites | 95 | 0 | 0 | 0 |

The final core verdict was **1.0 Compatible**, with zero advisory warnings. The Python run issued one warning. All eight existing mock scenarios and six profile regression tests passed. Edge exercised the profile selector, both verdicts, JSON download and rerun against the bundled core-only mock. The combined web run against the event server produced 60 core and 15 event results.

**Portable checks passed** describes behavior observable through the API under the selected fixture. The report lists transaction ordering, restart durability, catalog administration, retention and authorization revocation as separate backend evidence. Their earlier provider-level results are recorded above. [Runner instructions](../../../conformance-tests/README.md#industrial-events-v040-profile)

## Core acknowledgment coverage, build 8

- [x] Observed a real update from the demo's synthetic source before each acknowledgment. In both runs, `SUB-07` acknowledged through sequence 1 and `SUB-13` cleared through sequence 2 with `lastSequenceNumber=-1`. The checks look for stale batches after acknowledgment.
- [x] Verified the core SSE endpoint in both modes. With streaming enabled, the connection and stream takeover checks passed. With streaming disabled, `SUB-12` observed HTTP 501. Industrial Events streaming passed in both configurations.
- [x] Exercised both configurations over trusted loopback HTTPS against disposable PostgreSQL with two authenticated test principals.

| Configuration | Core passed | Core failed | Core warnings | Core skipped | Portable event checks |
|---|---:|---:|---:|---:|---|
| Core streaming enabled | 58 | 0 | 0 | 2 | 15 passed, 0 unverified |
| Core streaming disabled | 57 | 0 | 0 | 3 | 15 passed, 0 unverified |

Both core verdicts were **1.0 Compatible**. The enabled run skipped the disabled-stream check and the optional historical-value write. The disabled run skipped the two enabled-stream checks and that same optional write. The demo advertises historical-value writes as unsupported. Direct requests to `PUT /objects/history` returned HTTP 501 in both configurations.

All eight reference mock scenarios and all eleven Node regression tests passed. The core FastAPI tests recorded 18 passes, one existing in-process SSE skip and one dependency deprecation warning.

## Node.js conformance mock, December 4, 2026

- [x] Verified the original eight mock scenarios and eleven runner tests before implementation.
- [x] Added a separate opt-in Industrial Events implementation to the Node mock, using the shared synthetic manufacturing fixtures and a single-writer local file store.
- [x] Ran the build 8 CLI profile against both modes with event writes enabled and two distinct credentials available. The core-only mock accepted its primary credential, and the event mock accepted both.

| Mock mode | Core verdict | Core pass / fail / warn / skip | Event pass / fail / omitted / unverified |
|---|---|---|---|
| Default core 1.0 | Full 1.0 Compliance | 57 / 0 / 1 / 2 | 0 / 0 / 15 / 0 |
| Core 1.0 with Industrial Events | Full 1.0 Compliance | 57 / 0 / 1 / 2 | 15 / 0 / 0 / 0 |

Both runs used loopback HTTP (CORE-05 advisory). UPD-05 and SUB-12 check responses for disabled features. Both mock modes enabled current and historical updates and core SSE, so those two checks skipped. The combined CLI returned exit 2 for the default mock's **Not advertised** result and exit 0 for the opt-in mock's **Portable checks passed** result.

- [x] All eight Node self-test scenarios and all fifteen Node regression tests passed. Mock-specific checks covered concurrent idempotent publication, atomic acknowledgment rejection, durable registration progress, cursor purpose, timestamp precision and retry after forcibly terminating the writer process.
- [x] The independent Python OpenAPI, contract and live tests against the authenticated opt-in CLI mock recorded 95 passes, zero failures and zero skips. The OpenAPI validator emitted one deprecation warning.

The fixture uses a fixed two-revision catalog, uniform access and unlimited retention. It exercises process-restart durability. Restricted policy, forced retention gaps, schema migrations and production transport remain covered separately in the provider validation above. [Mock operation and configuration](../../../conformance-tests/README.md#run-the-industrial-events-mock)

### Explorer interoperability

The same Explorer web build (`f2f23a2`) passed the following walkthrough in Microsoft Edge against the opt-in Node mock and the FastAPI demo with PostgreSQL 16.16. Both servers used revision `722dd7d` and fresh synthetic data stores. The browser used anonymous development access over a same-origin loopback API proxy.

| Explorer action | Observed on both servers |
|---|---|
| Expand Mixer 1 and select the shared declaration | Exact-object discovery returned `conformance.mount.shared`. Its details showed mounts at both mixers. Its history was empty. |
| Choose **Subscribe** from the declaration and create a live registration | Explorer prefilled the canonical declaration ID and opened an SSE stream. |
| Publish `mixer-1:batch:2482` with `conformance.BatchCompleted` revision 2 | Explorer showed one pending delivery. The declaration history contained the same event ID, revision and payload, with the timestamp from the publication receipt. |
| Disconnect before acknowledgment, reload Explorer, reconnect and sync | The original subscription returned the same event once. |
| Choose **Acknowledge through event**, disconnect, reload, reconnect and sync again | The same registration returned an empty delivery array. |
