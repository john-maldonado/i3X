# Industrial Events authentication and authorization

Omitting top-level `security` runs the local demo with its configured development principal. This mode provides no production authentication. In an authenticated installation, provide a trusted Python adapter that validates the caller's credentials and obtains current permissions from the deployment's identity and policy services.

```json
{
  "security": {
    "authenticator": "deployment.identity:authenticate",
    "require_https": true
  }
}
```

The callable receives a Starlette `Request` and returns `EventAccess` or `None` for missing, expired, or revoked credentials. Both synchronous and asynchronous callables are supported. Read credentials from request headers or cookies. The adapter must be repeatable and must not consume the request body. Use a stable, non-reassignable principal identifier. HTTP parameters such as the client ID do not establish identity. The server checks authentication on core and event requests, with public discovery at `GET /info`. HTTPS defaults to required. Terminate TLS at the application server or at a deployment-controlled proxy and restrict trusted proxy addresses to your installation.

## Uniform access

A verified, active identity can be represented as `EventAccess(principal_id)`. It has access to all event operations and data. PostgreSQL binds subscriptions to the principal and binds cursors to the stream, effective scope and principal. Every client still needs its own authenticated identity.

## Restricted access

Use `EventAccess(principal_id, EventScope(...))` from `event_sources.security`. Each optional set limits one dimension. An omitted set permits all values in that dimension and an empty set permits none.

| Field | Values |
| --- | --- |
| `operations` | Exact event operation IDs from the served OpenAPI, including discovery, retrieval, publication, query, and each subscription action |
| `event_types`, `declarations`, `sources` | Allowed event type IDs, declaration IDs, and producer identifiers |
| `objects`, `object_types` | Visible contextual object IDs and object type IDs for template discovery |
| `generation` | Optional deployment-controlled policy generation for invalidating outstanding cursor coverage |

An occurrence's payload is an opaque application record. Grant access to its type, source, and declaration only to principals allowed to read that payload. The server filters explicit object references, declaration associations, contextual identity fields and historical related-object selectors. Core object-level permissions remain the responsibility of the host's core authorization policy.

The application revalidates authentication and permissions during long-running streams, including before sending the next buffered frame. Revocation closes the stream. A subsequent request with a changed grant cannot continue an old registration or resume cursor under an incompatible scope. An operator can create a new registration on the newly authorized stream.

## Verification

The backend-specific tests in `event_sources/tests/test_event_security.py` use an isolated PostgreSQL database and a loopback HTTP server with synthetic manufacturing events. They exercise both authenticated access policies and revocation. For the generic live tests, the test-only `event_sources.tests.auth_fixture:authenticate` adapter reads the two ephemeral bearer credentials from `I3X_TEST_TOKEN` and `I3X_TEST_OTHER_TOKEN` in the test server and runner processes. Set `require_https` to false only for a disposable local HTTP test. Use an actual deployment authenticator in production.
