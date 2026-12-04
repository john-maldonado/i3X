# i3X 1.0 Conformance Test Suite

Validates an [i3X](https://github.com/cesmii/i3X) server implementation against the **1.0 specification** and reports a compliance level. Built for the i3X working group and community server implementers.

> This suite is part of the i3X repository but is fully self-contained: all commands below are run **from this folder** (`cd` into it from the repo root first). It has zero runtime dependencies and needs only Node.js ≥ 18.17.

- **60 conformance tests** covering every required (MUST) behavior — transport & encoding, the `/info` capabilities contract, all Exploratory methods, current/historical value queries, the Subscribe lifecycle and sync acknowledgement — plus every optional (MAY) feature the server declares (updates, SSE streaming).
- **Optional features are never penalized for being omitted.** If a server *declares* a capability in `GET /info` but implements it incorrectly, that is a failure.
- Every failure explains **what's wrong** and links to the **exact section of the Implementation Guide** to consult.
- Zero runtime dependencies. Requires only **Node.js ≥ 18.17**.

## Quick start (from this folder)

```bash
npm start            # web UI → open http://localhost:8330
npm run mock         # (optional) known-good reference server at http://localhost:8331
```

Open http://localhost:8330, enter your server's versioned endpoint — e.g. `https://your-server.example.com/i3x/v1`, or `http://localhost:8331/v1` to try the bundled mock — and click **Run conformance tests**.

No browser needed? Use the CLI directly:

```bash
node bin/i3x-test.js run https://your-server.example.com/v1 --token <token>
```

Testing a dev/test server with a **self-signed TLS certificate**? Pass `--insecure` on the CLI, or tick *Accept self-signed TLS certificates* in the web UI. This disables certificate verification for the run; the results always flag it with an advisory warning (CORE-05) that does not affect the verdict. Development servers only.

> ⚠️ `npx serve` is **not** this tool — that's an unrelated npm package that serves static files. Until this package is published to npm, always run it via `npm start` / `npm run mock` / `node bin/i3x-test.js …` from this folder.

## Industrial Events v0.4.0 profile

In this fork, select **Core i3X 1.0 + Industrial Events v0.4.0** in the local web UI or add the CLI profile below. The default run checks core 1.0. A combined run reports the core verdict and a separate verdict for 15 portable event scenarios.

```bash
node bin/i3x-test.js run https://staging.example.com/v1 --profile industrial-events --json report.json
```

Provision the synthetic type revisions, object hierarchy and mounted declarations from the [shared fixture](industrial-events/fixtures.json). The test accounts need access to the fixtures. Discovery and an unbounded historical query can run without event writes. On a disposable server, select **Run event write checks** or add `--event-writes` to test publication, snapshot pagination, subscriptions, acknowledgments, filtering, replay, resume and multiplexed SSE. Each scenario uses a fresh source and cleans up its own subscriptions. Published occurrences remain durable. The global `--no-writes` option overrides event write consent. The upstream core subscription checks still create temporary core subscriptions.

For principal isolation checks, supply two distinct authenticated accounts with equivalent fixture access. The CLI accepts bearer credentials through `I3X_TEST_TOKEN` and `I3X_TEST_OTHER_TOKEN` in the environment. Explicit primary authentication takes precedence. The web UI accepts credentials entered for that run. Downloaded reports contain results and omit credentials.

| Event verdict | Interpretation | Combined CLI exit |
|---|---|---|
| Portable checks passed | Every applicable portable scenario passed. Individual optional capabilities may be omitted. | 0 |
| Partially verified | An applicable check needs a fixture, write access, two authenticated principals, or a supported advertisement. Each affected check gives the reason. | 2 |
| Not advertised | The server omitted the entire optional extension from its capabilities. | 2 |
| Checks failed | The advertisement or observed behavior violated a tested requirement. | 1 |

A failing core verdict always yields exit 1. The JSON report keeps the core `summary` and `results` at the top level and stores the event verdict, per-check outcomes, omitted capabilities and outstanding backend evidence under `profiles["industrial-events"]`. Required delivery and history scenarios still need fixture injection when API publication is disabled. Those checks remain unverified.

The portable profile covers the public wire interface. Restart durability, transaction ordering, schema administration, forced retention gaps, revocation and deployment-specific restrictions require controlled backend tests. The Python contract, live and provider suites supply complementary evidence. [Event conformance inventory](industrial-events/README.md)

## Compliance levels

| Verdict | Meaning |
|---|---|
| **Full 1.0 Compliance** | All MUST and all declared MAY behavior passed, and the type system exposes rich structured Object Types. |
| **1.0 Compliance, Immature Type System** | Everything passed, but every Object Type schema is a primitive scalar (`number`/`string`/…). i3X expects schema-aware structured types. |
| **1.0 Compatible** | All MUST behavior passed; one or more optional features (updates, streaming) were omitted. |
| **Not Compliant** | One or more MUST tests failed, or a declared optional feature behaves incorrectly. Failures are listed with spec links. |

Advisory **SHOULD**-level findings (e.g. plain-HTTP endpoints, runs with TLS certificate verification disabled, capability/behavior mismatches) appear as warnings and never affect the verdict.

## Using the hosted web page (public endpoints)

Open the test suite site, enter your server's full versioned endpoint (including the `/v1` prefix the spec requires, e.g. `https://your-server.example.com/i3x/v1`), choose your authentication (none / Bearer token / Basic / custom header), and click **Run conformance tests**. Progress streams live, test by test, and finishes with a verdict banner, per-failure spec links, and a downloadable JSON report.

> **Note on write tests:** if your server declares `update` capabilities, the suite verifies them by writing each sampled object's **current value back to itself** (non-destructive). Untick the write checkbox to skip writes entirely; update features are then reported as unverified.

## Running inside your own network (private endpoints)

If your endpoint isn't reachable from the public internet, run the identical experience locally. Clone or download this repository and:

```bash
npm start                             # local web UI (same page as the hosted version)
node bin/i3x-test.js run <endpoint>   # or pure CLI with live progress + summary
```

Once the package is published to npm, the no-install form also works:

```bash
npx i3x-test-suite serve
npx i3x-test-suite run https://i3x.intranet.example.com/v1 --token <token>
```

### CLI options

```
i3x-test run <endpoint> [options]
  --token <token>            Bearer token authentication
  --basic <user:pass>        HTTP Basic authentication
  --header "<Name: value>"   Custom header (e.g. API keys); repeatable
  --profile industrial-events  Also check Industrial Events v0.4.0
  --event-writes             Allow durable event fixtures and temporary event subscriptions
  --no-writes                Skip write tests even if update capabilities are declared
  --timeout <ms>             Timeout for all requests and stream operations (default 15000;
                             typical presets: 5000 🤩 / 15000 😃 / 30000 🙂 / 45000 😕)
  --insecure                 Accept self-signed TLS certificates (development only;
                             the run is flagged with an advisory warning, CORE-05)
  --json <file>              Write the full machine-readable report to a file
  --quiet                    Print only failures and the final summary
```

For a core-only run the exit code is `0` for any compliance/compatibility verdict and `1` for *Not Compliant* or *Error*.

```bash
i3x-test run https://staging.example.com/v1 --token "$I3X_TOKEN" --json report.json
```

## Reference mock server

A fully compliant in-memory reference server (the spec's demo pump-station model) ships with the suite — useful for seeing what *Full 1.0 Compliance* looks like, demoing the suite, and developing against a known-good peer:

```bash
i3x-test mock                  # http://localhost:8331/v1
i3x-test run http://localhost:8331/v1
```

It can also simulate spec violations to exercise the failure reporting (`MOCK_BREAK=reverseof,nullgood,nogzip,badbulk,noclearall,nosinglestream,noscope`), require auth (`MOCK_TOKEN=secret`), answer error messages in German (`MOCK_LOCALE=de`, still *Full 1.0 Compliance*), omit optional features (`MOCK_BREAK=omit-updates` → *1.0 Compatible*), or serve a primitive-only type registry (`MOCK_BREAK=primitive` → *Immature Type System*).

### Run the Industrial Events mock

From `conformance-tests`, start a second mock on a different port to keep the core-only target available.

```sh
npm run mock -- --industrial-events -p 8332
```

Run the combined profile against the second mock from another terminal.

```sh
node bin/i3x-test.js run http://localhost:8332/v1 --profile industrial-events --event-writes
```

The opt-in mock advertises all six v0.4.0 features at `GET /v1/info`. It serves two integer revisions of `conformance.BatchCompleted` and a synthetic cell with two mixers. For example, `GET /v1/eventdeclarations?relatedElementId=conformance.mount.mixer1` returns its mounted declarations before any publication. Use `POST /v1/events` to publish occurrences and the history, sync or SSE endpoints to consume them.

For the two isolation checks, supply distinct bearer credentials through `MOCK_TOKEN` and `MOCK_OTHER_TOKEN` in the server environment. Supply the matching values through `I3X_TEST_TOKEN` and `I3X_TEST_OTHER_TOKEN` in the runner environment. Both principals can read the same fixtures and own separate subscriptions and cursors. The mock identifies accounts by credential fingerprint, so replacing a token starts a new identity. With no credentials set, the development mock uses a single anonymous identity. Running `npm test` exercises both modes with disposable stores and generated credentials.

By default the event store lives at `.i3x-mock/events.json` under the launch directory. Select another local file with `--events-store <file>` or `MOCK_EVENTS_STORE`. Each accepted change is flushed and atomically replaces the file. Restart with the same store and credentials to retain occurrences, receipts, registrations and acknowledgments. One process at a time owns the store. After a process dies the next launch can recover its writer lock. If ownership cannot be established, check the PID in the adjacent lock file and verify all users of that store have stopped before manually clearing an abandoned lock.

The mock retains all accepted events, uses a fixed schema catalog and rewrites the file on each change. Use a fresh file for each disposable run. Historical page cursors expire after ten minutes or a restart. Consumption cursors remain valid across restarts. The core-only command `npm run mock` opens no event store.

## Deploying the public instance

The web version is a single self-contained Node process (static UI + an SSE endpoint that runs the suite server-side, avoiding browser CORS restrictions against target servers):

```bash
PORT=8330 node server/serve.js
# or: npx i3x-test-suite serve -p 8330
```

Put it behind any TLS-terminating reverse proxy — either at the root of a (sub)domain or under a path prefix. The UI uses only relative URLs, so prefix-stripping proxies work; with nginx the trailing slash on `proxy_pass` is what strips the prefix:

```nginx
location /i3x-test/ {
    proxy_pass http://127.0.0.1:8330/;   # trailing slash: /i3x-test/foo → /foo
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_buffering off;                  # required for the SSE progress stream
    proxy_read_timeout 1h;                # test runs stream for minutes
}
```

Operational notes:

- `I3X_MAX_RUNS` caps concurrent test runs (default 4).
- The runner makes outbound requests to user-supplied URLs by design. On a public deployment, isolate the process from internal networks (container/egress policy) as you would any URL-fetching service.
- No state is stored; reports exist only in the user's browser.

## What exactly is tested?

For core subscription acknowledgments, register objects with a changing synthetic value. `SUB-07` and `SUB-13` each poll for a nonempty batch up to the configured timeout. A quiet source produces a skip. With core streaming enabled, `SUB-09` and `SUB-14` exercise the stream. To exercise `SUB-12`, run the demo separately with `capabilities.subscribe.stream` set to `false` and verify HTTP 501. Core historical writes are optional and their availability is declared by `capabilities.update.history`.

| Area | Tests | Notes |
|---|---|---|
| Transport & `/info` | CORE-01…06 | unauthenticated `/info`, capabilities matrix, gzip; advisories for plain HTTP or unverified TLS (insecure mode) and for accepting unauthenticated requests |
| Exploratory | EXP-01…22 | namespaces, object/relationship types, `reverseOf` symmetry, objects, roots, filters, metadata, bulk order/size, per-item 404s, bidirectional relationship traversal, hierarchy reachability |
| Query | QRY-01…09 | VQT shape, quality/null pairing, **value-vs-type-schema conformance**, `maxDepth`/components semantics, history range & shapes |
| Update (MAY) | UPD-01…05 | write-back of current values, read-after-write, partial failure, historical writes, 501 honesty |
| Subscribe | SUB-01…16 | create/list/client scoping (`clientId` required → 400, cross-client access → 404)/register (idempotent, partial failure)/sync (batch shape, sequence acknowledgement, `lastSequenceNumber=-1` clear-all)/unregister/SSE stream (MAY, incl. single-stream takeover)/delete/404 after delete |

Normative sources: the [Implementation Guide](../spec/IMPLEMENTATION_GUIDE.md) and [Understanding Relationships](../spec/UNDERSTANDING_RELATIONSHIPS.md) in this repository's `spec/` directory, and the [OpenAPI definition](https://api.i3x.dev/v1/openapi.json) generated by this repository's demo server (response shapes mirrored in `lib/validators.js`). The suite and the specification version together on this branch; if the specification is revised, re-check the validators and test messages against it. Implementer help: [i3X Server Developer SDK docs](https://www.i3x.dev/sdk/category/server-developers).

## Development

```bash
npm test     # core scenarios, opt-in event conformance, runner regressions and restart tests
             # (compliant, updates-omitted, primitive types, broken, broken
             # subscriptions, auth ok, auth wrong) and asserts each verdict
```

Layout:

```
bin/i3x-test.js        CLI entry (run / serve / mock)
lib/engine.js          orchestrator: resolves base URL, runs tests, emits progress events
lib/report.js          verdict computation
lib/validators.js      envelope/shape/VQT validators mirroring the OpenAPI components
lib/client.js          HTTP client (auth, timeouts, raw gzip probe)
lib/specrefs.js        spec section links cited by every test
lib/tests/*.js         test definitions (transport, exploratory, query, update, subscribe)
server/                web UI + SSE API
mock/server.js         compliant reference server with optional break switches
test/selftest.js       end-to-end self-verification
```

---

*Copyright (C) CESMII, the Smart Manufacturing Institute. Test suite for the i3X 1.0 specification.*
