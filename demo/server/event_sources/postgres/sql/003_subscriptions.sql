-- Durable reliable-subscription state added after the initial schema.
BEGIN;
SET LOCAL search_path = i3x_events, public;

ALTER TABLE subscription
  ADD COLUMN dispatch_offset bigint NOT NULL DEFAULT 0
  CHECK (dispatch_offset >= 0);

ALTER TABLE registration
  ADD COLUMN wire_filter jsonb NOT NULL DEFAULT '{}',
  ADD COLUMN start_cursor text NOT NULL DEFAULT '',
  ADD COLUMN acknowledged_cursor text NOT NULL DEFAULT '',
  ADD COLUMN future_recorded_from timestamptz,
  ADD COLUMN retired_at timestamptz,
  ADD CONSTRAINT registration_wire_filter_object
    CHECK (jsonb_typeof(wire_filter) = 'object'),
  ADD CONSTRAINT registration_cursor_values
    CHECK (start_cursor <> '' AND acknowledged_cursor <> ''),
  ADD CONSTRAINT registration_retirement_time
    CHECK ((status = 'retired') = (retired_at IS NOT NULL));

ALTER TABLE registration
  ALTER COLUMN wire_filter DROP DEFAULT,
  ALTER COLUMN start_cursor DROP DEFAULT,
  ALTER COLUMN acknowledged_cursor DROP DEFAULT;

CREATE INDEX registration_dispatch
  ON registration (subscription_id, status, registration_id);

COMMIT;
