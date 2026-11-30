# i3X Events reference implementation — architecture and build handoff

> Hierarchy mounting clarification: see [RFC section 2.1](../../../spec/extensions/industrial-events/i3x-events-rfc-v0.4.md#21-hierarchy-mounting-and-object-centric-discovery). A declaration-capable provider must support exact object-centric discovery, including effective inherited declarations, without a global catalog scan by the client. Keep declaration identity separate from tree paths and object composition.

**Baseline:** unofficial RFC/OpenAPI v0.4.0. **Status:** catalog, publication,
retrieval, stable historical query, reliable sync subscriptions, replay/resume, and
SSE multiplexing are implemented in the official FastAPI demo server with PostgreSQL
16. `/info` advertises the verified baseline and optional flags when the provider is
enabled. This is a development reference, not a production-conformance claim. No
changes were made to the v0.4 wire contract.

## 1. Components and storage boundaries

- API adapter: explicit request/response validation against bundled OpenAPI; i3X envelopes, auth context, error mapping. Do not treat framework-generated OpenAPI as the normative contract. Integrate `/info` with the host i3X server rather than replacing existing core capabilities.
- Catalog: immutable type versions and base links, materialized effective schemas; standalone declarations and stable inherited IDs. Administration through fixture/config loader, not new normative HTTP endpoints. Validate positive, immutable integer revisions per event type (1 through 2147483647), cycles, base constraints, supported versions, declaration identity and retirement; no remote schema resolution from untrusted URLs.
- Event store: append idempotently, capture committed boundary, resolve replay start, read ordered bounded scans, query stable historical pages and retrieve occurrence. Return backend-native opaque positions through a typed internal interface. No global integer cursor assumption in the public API.
- Subscription store: owned containers, independent registrations, immutable canonical filters, original starts, issued positions and cumulative acknowledgments. For this backend both stores share one PostgreSQL transaction manager. Future backends must explicitly define how they coordinate durable publication, catalog, and consumption metadata; do not pretend arbitrary stores support cross-store atomicity.
- Authorization adapter: stable principal and scope identity, independently authorized operations, row-level filtering, versioned effective scope for resume. Test mode requires explicit local fixture auth; production requires TLS/auth integrated with host. Do not advertise production compliance for dev mode.

### Provider boundary and current implementation

`I3XEventProvider` is independent of `I3XDataSource`. The FastAPI lifespan creates
and starts it only when `events.enabled` is true, and closes it during shutdown.
The PostgreSQL provider reads its connection string indirectly from the environment
variable named by `events.provider.config.dsn_env`; connection strings and secrets
must not be committed to configuration. Provider database work is dispatched off the
application event loop so the same implementation works on Windows and Linux.

The provider exposes an internal `baseline` readiness flag. `/info` omitted
`capabilities.events` until every mandatory v0.4 baseline operation was implemented
and verified. The PostgreSQL provider now advertises the baseline plus declarations,
publication, payload filtering, replay, resume, and SSE streaming.

The implemented HTTP surface is `GET /eventtypes`, `GET /eventdeclarations`,
`POST /events`, `GET /events/{eventId}`, `POST /events/query`, and all eight
`/eventsubscriptions` lifecycle/delivery endpoints from the v0.4 contract. Catalog
administration is not a wire endpoint: startup reconciles the configured JSON fixture
transactionally while holding the same stream-head gate used by publication. Type
versions and declaration identity/inheritance fields are immutable; declaration
status, references, display name, and supported versions may evolve for future
acceptance.

## 2. Commit-ordered stream positions — critical invariant

A sequence or identity column is not a safe consumption watermark by itself. Writer A can allocate 101, writer B allocate 102 and commit first; a reader acknowledging 102 can permanently skip 101. Use one `stream_head` row as a transactional publication gate for the first implementation. Every append (including imported events) goes through it.

```text
BEGIN (READ COMMITTED, synchronous_commit = on)
  acquire stream_head row FOR UPDATE
  check caller authorization, existing receipt and request structural equality
  if identical retry: return stored receipt after transaction ends
  if conflict: reject without allocating
  validate exact immutable schema, declaration version/status and context
  position = last_position + 1
  recorded_at = max(clock_timestamp(), last_recorded_at)
  insert receipt; insert event with captured related IDs
  update stream_head to position and recorded_at
  pg_notify('i3x_events_wakeup', '')  -- transactional notification, hint only
COMMIT
return receipt only after successful commit
```

Prevalidate outside the gate where safe, then recheck mutable declarations and authorization under a documented lock order. Admin mutations that affect acceptance use the same gate (or compatible locks); never lock declaration then head in another path. `recordedAt` is an acceptance timestamp sampled inside the successful transaction, not a physical commit timestamp; document this precision. Use a monotonic wall-clock clamp to support recorded-time replay; no ordering promise for occurredAt. Enable fsync and synchronous_commit; verify deployment durability rather than claiming zero loss after every conceivable failover. Retried receipts must be subject to authorization, including original event context, and remain available after declaration retirement. Compare parsed JSON structural equality (PostgreSQL jsonb), not raw text or only a digest. Never acknowledge publication if commit outcome is uncertain; retry same ID.

Gate serialization intentionally trades throughput for simple correctness. Batching can be a private ingress optimization, but no public batch publication endpoint is added. Measure before scaling to partition/vector positions. No fixed event rate promised.

## 3. Historical queries

The first page captures the commit-ordered stream head `H`; all pages restrict
`position <= H`. Queries apply the canonical filter and inclusive-start,
exclusive-end bounds before keyset ordering by
`(selected_timestamp, event_id COLLATE "C")` ascending. The persisted page token
binds filter, time basis/bounds, scope, stream identity, `H`, and the last sort key;
`limit` is intentionally not bound. Tokens expire after
`snapshot_ttl_seconds` (300 by default), survive provider restart, and never reopen a
new snapshot silently. Snapshot tokens are purpose-separated from page and future
consumption cursors.

MVP trimming is disabled. Two-sided bounded queries report `unknown` because no
import provenance proves completeness; open-ended queries report `availableOnly`.
Future retention requires trim metadata and coverage evidence for both time bases.
Late occurrence timestamps mean occurred-time coverage cannot be inferred from the
earliest retained row alone. A known future gap must return 410; it must never be
silently truncated.

## 4. Subscription mechanics

Create/register captures committed head H for live (exclusive). Replay starts
immediately before the first retained position whose `recordedAt` reaches the
requested instant. A future replay timestamp remains a durable lower-bound guard in
registration and cursor state across restart/resume. Resume validates cursor scope,
canonical filter, stream identity, and retention. Only explicit `earliestAvailable`
may repair a retention gap and sets `historyGapAccepted`. Retired registration IDs
cannot be reused. Initial registration creation is atomic; equivalent register
retries preserve the original start and current progress.

For each active registration scan a bounded range of positions strictly greater than acknowledged position (or transient sent position within SSE connection). Read a committed head H and scan in ascending position. Advance a checkpoint only across positions actually examined; do not advance past an undelivered matching event when the response limit is reached. A matching event delivery has its own cursor; after an entire returned batch is processed, checkpoint acknowledges any following examined nonmatches. Empty matches can produce an advancing checkpoint. Persist all issued positions before returning or writing frames; do not infer receipt from socket writes. Bound scanned rows and matching output independently; round-robin registrations for fairness. Reconnect always restarts at ack, not transient send position. Unacknowledged duplicates are allowed; never coalesce.

One sync or SSE delivery operation per subscription: dedicated session-scoped PostgreSQL advisory lock on a stable subscription lock key; use collision-safe key assignment (or handle collision as contention), not a transaction lock held for entire SSE. Keep that connection dedicated, release in finally, and close on errors. Separate short transactions for each dispatch batch, mutations and acknowledgments, locking subscription then registrations in stable order; do not hold row locks across socket writes. Mutations can occur during SSE. Recheck ownership, scope and active status before dispatch; authorization changes invalidate affected cursor coverage, close or halt without leaking content. Authorization races across network writes require a documented boundary; already sent data cannot be recalled.

Ack: validate entire array and lock all targeted registrations before updating any. Verify exact issued token digest belongs to that registration (or recognized idempotent retry); not merely a valid resume token or position less than a max. Enforce issued positions, scope, non-retired registration and valid cursor type. Update ack to max(current, supplied). Preserve issued digests needed for stale retries; MVP keeps them for registration lifetime. Production cleanup policy is unresolved. Consumer may safely quarantine unsupported schemas before cumulative ack. No NACK or server DLQ. Unregister changes status to retired; delete removes subscription; disconnect does neither. Expiration removes subscription state but not stream cursor key. Retention gaps halt individual registrations; other registrations continue. LISTEN/NOTIFY is a latency optimization only, periodic polling is the correctness fallback.

## 5. Cursor codec and filter implementation

Migration 002 implements distinct token purposes (`consumption`, `page`,
`snapshot`) as opaque random values with indexed server-side claims. Historical
tokens bind deployment stream ID, authorization-scope fingerprint, canonical filter
and query hashes, snapshot boundary, sort key, and expiry. They persist across
restart, are unguessable, and must be redacted from logs. Never use historical tokens
as ACK or resume cursors. Migration 003 adds immutable wire filters, start/current
cursors, future replay guards, retired-ID evidence, and fair dispatch state.
Consumption cursors remain independent of subscription deletion. Automatic registry
cleanup stays disabled until its resume and stale-ACK horizon is specified.

Canonical filters normalize only the equivalences specified in RFC 6: selector sets, predicate conjunction sets, default includeDerivedTypes=false and predicates=[], type-version pairs, JSON object member order, `in` set values. Preserve omitted vs empty selectors and ordinary array order. JSON numbers compare mathematically (including 1 and 1.0), distinct from booleans; use exact decimals on parsing to avoid rounding large integers. Validate JSON Pointer syntax and operators. Use one predicate evaluator for query and subscribe first, then push safe filters into SQL as optimization; never apply SQL LIMIT before accounting for rejected candidates. Derived matching follows immutable versioned ancestry, exact typeVersions independently filters. Context matches acceptance-time captured reference IDs, no automatic descendant expansion. PostgreSQL JSONB comparison alone is not a substitute for all wire predicate semantics.

## 6. Delivery staging and acceptance gates

| Milestone | Deliverables | Acceptance gate |
|---|---|---|
| 1 | Compose, migration, fixture loader, durable publication and GET/catalog | Concurrent publishers, commit rollback, lost HTTP receipt, restart and V1/V2 validation |
| 2 | Filter evaluator, opaque token store, history/query and pagination | Stable snapshot under concurrent writes, late timestamps, canonical filter parity |
| 3 | Create/list/register/unregister/delete, sync/ack, replay/resume | Independent registrations, atomic ACK, duplicate retry, cursor mismatch, concurrent delivery conflict |
| 4 | SSE, checkpoint/gap frames, reconnection and scope checks | Dynamic registration, ACK while streaming, disconnect/restart, missed notification fallback |
| 5 | Host integration, TLS/auth, retention driver, fault-injection harness | Full live kit, coverage gaps, expired cursors, multi-principal revocation, upstream i3X compatibility |

Fixture data uses synthetic manufacturing types and randomized event IDs on a
disposable database. Deterministic publication concurrency, restart/redelivery,
atomic ACK, cursor mismatch, retention-gap, dynamic SSE registration, and delivery
lease tests run against PostgreSQL. The merged contract validator, live extension
kit, and upstream core suite are release gates.

## 7. Open issues / proposed decisions

- Derived type matching, scope changes and catalog evolution: define what invalidates old cursors when an authorization policy changes; new types naturally match future all-version subscriptions but historical reinterpretation is not allowed.
- Publication lock performance, receipt retention/privacy, issued-token cleanup,
  catalog pagination, subscription-create idempotency, LISTEN/NOTIFY latency, and
  deployment-specific identity integration remain operational choices. Infrastructure
  schedules trimming. A bounded query with evidence of matching loss returns 410.
- Application code enforces immutable records, schema validation, ancestry cycles,
  accepted versions, issuance semantics, and authorization. Add least-privilege
  roles and administrative routines before production deployment. Migrations 001 through 007 have been exercised on PostgreSQL 16.16, including
  upgrade from a populated pre-amendment database.

## 8. Local semantic checks

From `demo/server`, `python -m pytest -q event_sources/tests` runs the in-memory
semantic tests. Setting `I3X_EVENTS_TEST_DATABASE_URL` also enables live PostgreSQL
catalog, publication, concurrency, restart, historical-query, cursor, sync/ACK,
replay/resume, SSE, and HTTP integration tests. The companion RFC and OpenAPI remain
unchanged v0.4 snapshots.

## 9. Disposable PostgreSQL development environment

The Compose environment pins PostgreSQL 16.16, applies every numbered SQL migration
when its named volume is first created, enables `fsync` and `synchronous_commit`,
and publishes PostgreSQL only on loopback port 55432 by default.

```powershell
docker compose -f demo/server/event_sources/postgres/compose.yaml up -d --wait
$env:I3X_EVENTS_TEST_DATABASE_URL = "postgresql://i3x_events@127.0.0.1:55432/i3x_events"
cd demo/server
..\..\.venv\Scripts\python.exe -m pytest -q event_sources/tests
```

For application startup, set the same URL in `I3X_EVENTS_DATABASE_URL`, copy
`config-example.json` to the ignored `config.json`, and set `events.enabled` to
`true`. The example config loads synthetic manufacturing definitions from
`event_sources/fixtures/manufacturing.json`. `I3X_CONFIG_PATH` may instead point to
a deployment-specific JSON file.

`events.development_security` supplies stable local principal/scope identifiers so
provider authorization boundaries are explicit in tests. It is not authentication;
production event endpoints require integration with a real host authentication and
authorization adapter before production deployment.

For a disposable volume created before migrations 002, 003, or 004 were added, apply each
missing migration once, in order, before starting the provider:

```powershell
docker compose -f demo/server/event_sources/postgres/compose.yaml exec -T postgres `
  psql -U i3x_events -d i3x_events -v ON_ERROR_STOP=1 `
  -f /docker-entrypoint-initdb.d/002_query_tokens.sql
docker compose -f demo/server/event_sources/postgres/compose.yaml exec -T postgres `
  psql -U i3x_events -d i3x_events -v ON_ERROR_STOP=1 `
  -f /docker-entrypoint-initdb.d/003_subscriptions.sql
docker compose -f demo/server/event_sources/postgres/compose.yaml exec -T postgres `
  psql -U i3x_events -d i3x_events -v ON_ERROR_STOP=1 `
  -f /docker-entrypoint-initdb.d/004_declaration_discovery.sql
```

`events.provider.config.snapshot_ttl_seconds` controls historical token lifetime and
must be a positive integer. `subscription_scan_limit` bounds rows examined per
registration and dispatch pass; `stream_poll_seconds` controls the correctness
polling interval for SSE. All must be positive.

The Compose service uses PostgreSQL `trust` authentication only for this disposable
developer database and binds the host port to `127.0.0.1`. It is not a production
authentication design. Stop the service while retaining data with:

```powershell
docker compose -f demo/server/event_sources/postgres/compose.yaml down
```

To recreate the disposable database from all migrations, add `--volumes`; this
permanently deletes the Compose event database volume and must never be used on a
non-disposable deployment.

See [OPERATIONS.md](OPERATIONS.md) for rollout, TLS/auth integration,
backup/restore, retention, monitoring, fault injection, and the reproducible
synthetic manufacturing demonstration.
