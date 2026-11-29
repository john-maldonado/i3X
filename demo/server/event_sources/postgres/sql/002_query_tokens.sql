-- Opaque historical cursor registry and collation-stable pagination indexes.
BEGIN;
SET LOCAL search_path = i3x_events, public;

CREATE TABLE cursor_token (
  token text PRIMARY KEY,
  purpose text NOT NULL CHECK (purpose IN ('snapshot', 'page', 'consumption')),
  stream_id uuid NOT NULL,
  scope_fingerprint text NOT NULL,
  filter_fingerprint text NOT NULL,
  query_fingerprint text NOT NULL,
  claims_json jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz,
  CHECK (jsonb_typeof(claims_json) = 'object')
);

CREATE INDEX cursor_token_expiry ON cursor_token (expires_at);
CREATE INDEX event_recorded_c ON event_log (recorded_at, event_id COLLATE "C");
CREATE INDEX event_occurred_c ON event_log (occurred_at, event_id COLLATE "C");

COMMIT;
