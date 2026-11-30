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

1. `001_initial.sql` — catalog, commit-ordered event log, receipts, and base
   subscription tables.
2. `002_query_tokens.sql` — opaque cursor registry and deterministic history indexes.
3. `003_subscriptions.sql` — durable registration cursors, replay guards, retirement
   evidence, and fair dispatch state.
4. `004_declaration_discovery.sql` — indexed object-centric declaration lookup for
   explicit associations and inherited instance declarations.

Take a consistent database backup before migration. Migrations are additive and do
not include destructive down scripts. Verify startup health, `/info`, a publish/get
round trip, a historical query, and a create/sync/ack/delete subscription cycle after
rollout. Roll application code back only after confirming that the older version
safely ignores newer columns; do not remove migration state as an emergency rollback.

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

The reference provider does not trim event history automatically. Retention is an
infrastructure responsibility, but deleting rows without atomically advancing
`trimmed_through` under the stream-head gate is unsafe. A future retention driver must
also maintain time-basis coverage evidence, halt overtaken registrations, and return
explicit 410 errors rather than silently skipping history.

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

With the disposable database running, execute the PostgreSQL test suite from
`demo/server`:

```powershell
$env:I3X_EVENTS_TEST_DATABASE_URL = "postgresql://i3x_events@127.0.0.1:55432/i3x_events"
..\..\.venv\Scripts\python.exe -m pytest -q event_sources/tests
```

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
