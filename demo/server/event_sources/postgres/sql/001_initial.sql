-- Proposed PostgreSQL 16+ reference schema. Not part of the wire standard.
-- Apply to a disposable database. Runtime privileges and routines are future work.
BEGIN;
CREATE SCHEMA i3x_events;
SET LOCAL search_path = i3x_events, public;
CREATE TABLE stream_head (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  stream_id uuid NOT NULL UNIQUE,
  last_position bigint NOT NULL DEFAULT 0 CHECK (last_position >= 0),
  last_recorded_at timestamptz NOT NULL DEFAULT '-infinity',
  trimmed_through bigint NOT NULL DEFAULT 0 CHECK (trimmed_through >= 0),
  CHECK (trimmed_through <= last_position)
);
INSERT INTO stream_head (stream_id) VALUES (gen_random_uuid());
CREATE TABLE event_type (
  element_id text PRIMARY KEY,
  namespace_uri text NOT NULL,
  source_type_id text NOT NULL
);
CREATE TABLE event_type_version (
  element_id text NOT NULL REFERENCES event_type,
  version text NOT NULL,
  display_name text NOT NULL,
  abstract boolean NOT NULL DEFAULT false,
  base_element_id text,
  base_version text,
  effective_schema jsonb NOT NULL,
  PRIMARY KEY (element_id, version),
  FOREIGN KEY (base_element_id, base_version) REFERENCES event_type_version MATCH FULL,
  CHECK (base_element_id IS NULL OR (base_element_id, base_version) <> (element_id, version))
);
CREATE TABLE declaration (
  element_id text PRIMARY KEY,
  display_name text NOT NULL,
  event_type_id text NOT NULL REFERENCES event_type,
  status text NOT NULL CHECK (status IN ('active','retired')),
  template_for_type_element_id text,
  inherited_from text REFERENCES declaration,
  instance_element_id text,
  references_json jsonb NOT NULL DEFAULT '[]',
  UNIQUE (element_id, event_type_id),
  UNIQUE (inherited_from, instance_element_id),
  CHECK (jsonb_typeof(references_json) = 'array'),
  CHECK ((inherited_from IS NULL) = (instance_element_id IS NULL)),
  CHECK (template_for_type_element_id IS NULL OR inherited_from IS NULL)
);
CREATE TABLE declaration_version (
  declaration_id text NOT NULL,
  event_type_id text NOT NULL,
  version text NOT NULL,
  PRIMARY KEY (declaration_id, version),
  FOREIGN KEY (declaration_id, event_type_id) REFERENCES declaration (element_id, event_type_id),
  FOREIGN KEY (event_type_id, version) REFERENCES event_type_version (element_id, version)
);
-- Receipt remains after event retention; intentionally retain full request in MVP
-- for exact structural equality. Future privacy/retention policy must address this.
CREATE TABLE publication_receipt (
  event_id text PRIMARY KEY,
  position bigint UNIQUE NOT NULL CHECK (position > 0),
  recorded_at timestamptz NOT NULL,
  original_request jsonb NOT NULL,
  UNIQUE (event_id, position, recorded_at)
);
CREATE TABLE event_log (
  position bigint PRIMARY KEY,
  event_id text UNIQUE NOT NULL,
  event_type_id text NOT NULL,
  event_version text NOT NULL,
  occurred_at timestamptz NOT NULL,
  recorded_at timestamptz NOT NULL,
  source text NOT NULL,
  declaration_id text,
  correlation_id text,
  causation_id text,
  payload jsonb NOT NULL,
  references_json jsonb NOT NULL DEFAULT '[]',
  related_element_ids text[] NOT NULL DEFAULT '{}',
  FOREIGN KEY (event_id, position, recorded_at) REFERENCES publication_receipt (event_id, position, recorded_at),
  FOREIGN KEY (event_type_id, event_version) REFERENCES event_type_version (element_id, version),
  FOREIGN KEY (declaration_id, event_type_id) REFERENCES declaration (element_id, event_type_id),
  CHECK (jsonb_typeof(references_json) = 'array')
);
CREATE INDEX event_recorded ON event_log (recorded_at, event_id);
CREATE INDEX event_occurred ON event_log (occurred_at, event_id);
CREATE INDEX event_type_position ON event_log (event_type_id, position);
CREATE INDEX event_declaration_position ON event_log (declaration_id, position);
CREATE INDEX event_source_position ON event_log (source, position);
CREATE INDEX event_correlation_position ON event_log (correlation_id, position);
CREATE INDEX event_related ON event_log USING gin (related_element_ids);
CREATE TABLE subscription (
  subscription_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  principal_id text NOT NULL,
  client_id text NOT NULL,
  display_name text,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz
);
CREATE INDEX subscription_owner ON subscription (principal_id, client_id);
CREATE TABLE registration (
  subscription_id uuid NOT NULL REFERENCES subscription ON DELETE CASCADE,
  registration_id text NOT NULL,
  canonical_filter jsonb NOT NULL,
  filter_fingerprint text NOT NULL,
  scope_fingerprint text NOT NULL,
  original_start jsonb NOT NULL,
  start_position bigint NOT NULL CHECK (start_position >= 0),
  ack_position bigint NOT NULL,
  history_gap_accepted boolean NOT NULL DEFAULT false,
  status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','gap','retired')),
  PRIMARY KEY (subscription_id, registration_id),
  CHECK (ack_position >= start_position)
);
-- A valid signed resume cursor is not necessarily an issued ACK for this registration.
-- Persist exact token digests before exposing delivery/checkpoint to a client.
CREATE TABLE issued_position (
  subscription_id uuid NOT NULL,
  registration_id text NOT NULL,
  cursor_digest text NOT NULL,
  position bigint NOT NULL CHECK (position >= 0),
  issued_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (subscription_id, registration_id, cursor_digest),
  FOREIGN KEY (subscription_id, registration_id) REFERENCES registration ON DELETE CASCADE
);
CREATE INDEX issued_by_position ON issued_position (subscription_id, registration_id, position);
COMMIT;
