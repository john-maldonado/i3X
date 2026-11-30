# Industrial Events reference operations

This document operates the optional PostgreSQL Industrial Events provider in the
official i3X 1.0 demo server. It is a development reference, not a production
security or high-availability profile.

## Configuration and secrets

Set `events.enabled` to `true` and select the `postgres` provider. The checked-in
example references `I3X_EVENTS_DATABASE_URL` through `dsn_env`; keep the connection
string in the deployment secret manager or process environment, never in the JSON
configuration or repository. `development_security` supplies deterministic test
principal/scope identifiers only. Replace it with the host's authenticated principal
and authorization-scope adapter before production use.

Terminate TLS at the application server or a trusted reverse proxy. The demo's
loopback PostgreSQL Compose service uses `trust` authentication and must not be
exposed beyond a disposable developer workstation.

## Migrations and rollout

Fresh Compose volumes apply numbered migrations in order. Existing databases must
apply missing migrations exactly once with `psql -v ON_ERROR_STOP=1` before deploying
code that requires them:

1. `001_initial.sql` â€” catalog, commit-ordered event log, receipts, and base
   subscription tables.
2. `002_query_tokens.sql` â€” opaque cursor registry and deterministic history indexes.
3. `003_subscriptions.sql` â€” durable registration cursors, replay guards, retirement
   evidence, and fair dispatch state.
4. `004_declaration_discovery.sql` â€” indexed object-centric declaration lookup for
   explicit associations and inherited instance declarations.
5. `005_integer_revisions.sql` — transactional per-type revision conversion.
6. `006_manufacturing_hierarchy.sql` — targeted repair of the original pump fixture.
7. `007_history_gap_evidence.sql` — acceptance-time evidence for retention gaps.

Verify provider startup, `/info`, a publish/get round trip, a historical query,
and a create/sync/ack/delete subscription cycle after rollout.

See [authentication and authorization](AUTHORIZATION.md) for authenticated deployment configuration, event policy scopes, and streaming credential renewal.

### Upgrade an existing SemVer catalog

Apply 005 through 007 with event servers stopped, after verifying a restorable backup.
Compose initializer scripts run only when creating a database. Apply each new SQL
file in order with `psql -v ON_ERROR_STOP=1` on existing databases. Rehearse on
a restored copy first. Restore the complete pre-upgrade backup to roll back.

- `005_integer_revisions.sql` converts event schema, pinned base, declaration and
  log columns, receipt envelopes and persisted registration filters in a transaction.
  Inspect `SELECT * FROM i3x_events.legacy_revision_map ORDER BY element_id, revision`
  and translate external fixture catalogs, clients and pending producer retries by
  that mapping. Ranks start at one per type. Numeric major/minor/patch sort first,
  with prereleases before releases and bytewise label order to break ties. Selector-only
  labels follow assigned versions. Existing identifiers, payloads and ingestion positions
  are preserved. Review selector-only labels where `previously_assigned=false`.
  Their registrations enter the gap state and their cursors expire because no
  prior schema can establish the intended revision. Re-register using explicitly
  chosen integer pins and a replay boundary.
- Registration filters are canonicalized with numeric pins. Issued tokens and ACK
  positions survive when their old filter fingerprint can be reconstructed. All old
  historical snapshots/pages and consumption tokens with unreconstructible filters
  explicitly expire. Reissue a history query or start a new registration with an
  explicit recorded-time replay and deduplicate by event ID.
- `006_manufacturing_hierarchy.sql` corrects the shipped pump template association.
  `007_history_gap_evidence.sql` captures acceptance-time object IDs on trim.
  Roll the server, SDK and Explorer together after mapping external catalogs. The
  capability version is still `"0.4.0"`; it cannot distinguish the two wire formats.
- Before adding a new revision, check the per-type maximum. Reimporting an identical
  revision is safe. An incompatible schema can be assigned a larger revision.
  For an already assigned historical revision missing from this database, a trusted
  operator may set `historicalImport: true` on that entry in the provisioning
  catalog after verifying its authoritative schema and identity. Existing revisions
  remain immutable even in import mode. This field is private to provisioning.
  If a previously provisioned schema had broken local references, leave its stored
  revision intact and provision the corrected schema as a new revision.

## Durability, backup, and restore

Run PostgreSQL with `fsync=on` and `synchronous_commit=on`. Back up the entire
`i3x_events` schema in one consistent PostgreSQL snapshot: catalog versions, stream
head, occurrence log, publication receipts, subscriptions, registrations, issued
positions, and cursor registry form one recovery unit. A partial restore can break
idempotency or make acknowledged progress unsafe.

After restore, verify the `stream_head.stream_id` and `last_position`, then run the
integration and live conformance suites. Restoring with the original stream identity
preserves cursor scope only when all cursor and event state comes from the same
snapshot. A deliberately new stream identity invalidates old cursors and must be
communicated as a recovery boundary.

## Retention and cursor cleanup

Retention scheduling belongs to infrastructure. Delete an event-log prefix and
advance `trimmed_through` atomically under the stream-head lock. Row deletion
captures the original related IDs on the durable receipt. Preserve receipts and
this evidence to support both deduplication and bounded history queries. Queries
check for matching, visible loss through their snapshot position on every page.
For pre-upgrade trims, explicit references remain provable from receipts. Coverage
without sufficient provenance is reported as unknown.

Historical snapshot/page tokens expire according to `snapshot_ttl_seconds`.
Consumption cursors and issued ACK evidence currently remain durable. Do not add token
cleanup until the deployment defines a resume horizon and preserves the evidence
needed for idempotent stale acknowledgments.

## Delivery and scaling

Publication intentionally serializes on one stream-head row so positions reflect
commit visibility. This prioritizes correctness over throughput. Measure the workload
before introducing partitions or batching; changing position topology requires a
backend-private cursor implementation without changing the public API.

`subscription_scan_limit` bounds examined rows per registration and pass.
`stream_poll_seconds` controls SSE polling latency. PostgreSQL NOTIFY is emitted on
publication but is not yet consumed by the provider; polling is the correctness path.
One sync or SSE delivery operation may be active per subscription. A conflict returns
409 `DELIVERY_CONFLICT`.

Monitor provider startup/health failures, PostgreSQL durability settings, stream-head
progress, registration gaps, delivery conflicts, cursor-registry growth, transaction
latency, and database capacity. Never log database URLs, bearer tokens, opaque
cursors, event payloads containing sensitive data, or raw authorization context.

## Validation and synthetic demonstration

Enabling the bundled manufacturing catalog with the mock data source adds
Mixing Cell, Mixer 1 and Mixer 2 to the ordinary object tree. Open either
mixer to inspect its inherited completion declaration and their shared batch
declaration. Either mount uses the same shared ID for history and subscriptions.
The pump alarm retains its original ID across upgrades; migration 006 corrects
the old synthetic template's object type.

The PostgreSQL provider materializes templates from the configured exploratory
instance and type sources, including transitive `InheritsFrom` type links.
Targeted discovery checks the current object and its ancestry. Global discovery
also reconciles added or removed instances. Effective IDs depend on template
and instance identities and survive moves, renames, schema revisions and
restart. Removing an instance retires its former effective declaration and
clears the mount while retaining historical occurrence context.

With the disposable database running, execute the PostgreSQL test suite from
`demo/server`:

```powershell
$env:I3X_EVENTS_TEST_DATABASE_URL = "postgresql://i3x_events@127.0.0.1:55432/i3x_events"
..\..\.venv\Scripts\python.exe -m pytest -q event_sources/tests
```

To include the migration tests, set `I3X_EVENTS_TEST_MIGRATION_ADMIN_URL` to an
administrative connection on a disposable PostgreSQL cluster. Each test creates
a fresh randomly named database and removes it on completion. Set
`I3X_EVENTS_RUN_DOCKER_RESTART_TEST=1` only with `COMPOSE_PROJECT_NAME` and
`I3X_EVENTS_POSTGRES_PORT` pointing at the matching disposable Compose cluster.

Start the enabled demo server, then run the public-data manufacturing demonstration:

```powershell
..\..\.venv\Scripts\python.exe event_sources/demo_manufacturing.py `
  --base-url http://127.0.0.1:8080
```

If authentication is enabled, put the bearer token in `I3X_DEMO_TOKEN`; do not pass
it on the command line. The demo uses randomized identifiers and synthetic batch
weights, acknowledges its deliveries, and deletes its subscription. Published
occurrences remain immutable by design.

The Docker restart fault test is deliberately opt-in because it restarts the
Compose PostgreSQL service. Run it only against the disposable local database:

```powershell
$env:I3X_EVENTS_RUN_DOCKER_RESTART_TEST = "1"
..\..\.venv\Scripts\python.exe -m pytest -q `
  event_sources/tests/test_database_restart.py
```
