# i3X Industrial Events — Conformance starter kit

Target: unofficial extension draft 0.4.0. Not a CESMII certification suite. The [RFC](../../spec/extensions/industrial-events/i3x-events-rfc-v0.4.md) and [OpenAPI contract](../../spec/extensions/industrial-events/i3x-events-openapi-v0.4.yaml) are the canonical revision 0.4 documents. Tests load the contract directly from the repository; fixtures are synthetic.

## Run

```sh
cd conformance-tests/industrial-events
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
pytest -q test_contract.py
```

The contract suite checks all component schemas with JSON Schema 2020-12, local references, request shape examples, unique operation IDs, and full OpenAPI validation when its dependency is installed.

To exercise a disposable implementation, provision the two event types in `fixtures.json` using your server's configuration mechanism. Type administration is intentionally outside this API. Use a test principal with permission to discover the fixture types, publish, query and subscribe. Set the base URL including `/v1`, and explicitly opt into writes:

```sh
export I3X_TEST_BASE_URL=https://localhost:8443/v1
export I3X_TEST_ALLOW_WRITES=1
# If required, set I3X_TEST_TOKEN securely in your shell.
pytest -q test_live.py
```

Use a trusted TLS certificate (or configure the requests CA bundle). The test suite does not disable TLS verification. The tests use fresh sources, client IDs and event IDs to isolate runs. Subscriptions are cleaned up best effort; immutable published occurrences remain in the backend. Never point this suite at production. Tests dependent on publishing are skipped if publication is not advertised; a fixture injection adapter for read-only servers is still needed. Ten-second delivery deadlines are a harness assumption, not a specification SLA. Server configuration, fault injection, restart, retention trimming and multi-principal setup require a backend-specific driver.

## Test inventory

| Area | Profile | Automated coverage | Additional test needed |
|---|---|---|---|
| Types | Core | Discover V1/V2; component validation | Inheritance, abstract types, immutable schema history |
| Queries | Core | Snapshot pagination with late event (requires publish) | Known vs unknown coverage, time boundaries, pagination invalidation, read-only fixture injection |
| Subscriptions | Core | Create, list, register, unregister, delete; live activation; no coalescing; unacknowledged redelivery | Multi-partition progress, empty checkpoints, stale/fabricated/atomic acknowledgments |
| Schema version | Core | V1-pinned vs all-version independent registration (requires publish) | Future version registration, schema retirement, quarantine workflow |
| Publication | Optional | Duplicate acceptance, conflicting identity, schema rejection, retrieval | Crash/restart after durable acceptance, response-loss retry, retirement |
| Replay/resume | Optional | Replay from recordedAt and resume after deletion | Replay-to-live under load, cursor scope mismatch, expiration and explicit earliest available fallback |
| Payload filtering | Optional | History/subscription predicate parity | Missing fields, all operators and operand validation |
| Declarations | Optional | Wire schemas only | Standalone, multiple contexts, stable inherited identity, declaration/version mismatch, retirement |
| SSE | Optional | Wire schema only | Reconnect and redelivery, live register/unregister, ACK while streaming, gap frame, concurrent delivery conflict |
| Authorization | Core | Not automated | Two-principal isolation, revocation during delivery, cross-scope cursor, redaction |
| Core compatibility | Core integration | Guide comparison only | Run upstream i3X 1.0 conformance suite on integrated server |

## Release gate

A passing starter kit alone does not establish conformance. Complete all applicable behavioral tests and failure-injection scenarios in the matrix, and validate the merged core+extension OpenAPI and existing i3X compatibility before claiming support. Record skipped tests separately from passes. Capability claims must be tested independently. An implementation without publish still needs an independent way to seed events into its backing store for mandatory core tests.

## Revision 0.4 changes

All six approved recommendations are now incorporated: client-assigned registration IDs, canonical filter-bound cursors, explicit historical coverage, nonreusable event identity, SSE checkpoints, and mandatory machine-readable error codes. Tests added for registration retry/conflict/retirement, equivalent and mismatched resume filters, checkpoint shape, coverage values, and error status consistency. Subscription creation retry safety and read-only fixture injection remain open. Backend-driven coverage gaps, scope changes, SSE checkpoint progression, restart durability and upstream conformance remain untested. Historical snapshot tokens are deliberately distinct from consumption tokens.

## Recorded local run

On 2026-11-29, 64 contract checks passed, including formal OpenAPI 3.1
validation. Ten live tests were skipped because the mandatory subscription baseline
is not complete and the demo therefore does not advertise `capabilities.events`.
Provider and HTTP integration behavior is exercised separately by the demo-server
PostgreSQL test suite.
