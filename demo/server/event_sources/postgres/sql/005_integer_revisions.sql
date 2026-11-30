-- Run offline, after 004. PostgreSQL rolls back all data and DDL on failure.
BEGIN;
SET LOCAL search_path = i3x_events, public;
LOCK TABLE stream_head, event_type_version, declaration_version, event_log,
  publication_receipt, registration, issued_position, cursor_token IN ACCESS EXCLUSIVE MODE;

-- Keep the translation available to operators converting their external catalogs.
-- Previously unassigned selectors follow assigned revisions within each type.
CREATE TABLE legacy_revision_map (
  element_id text NOT NULL,
  legacy_version text NOT NULL,
  revision integer NOT NULL CHECK (revision > 0),
  previously_assigned boolean NOT NULL,
  PRIMARY KEY (element_id, legacy_version),
  UNIQUE (element_id, revision)
);
WITH candidates AS (
  SELECT element_id, version, true AS assigned FROM event_type_version
  UNION ALL
  SELECT original_request #>> '{eventType,elementId}', original_request #>> '{eventType,version}', false
    FROM publication_receipt
  UNION ALL
  SELECT ref->>'elementId', ref->>'version', false
    FROM registration CROSS JOIN LATERAL jsonb_array_elements(wire_filter->'typeVersions') ref
), labels AS (
  SELECT element_id, version, bool_or(assigned) AS assigned,
    regexp_match(version, '^([0-9]+)\.([0-9]+)\.([0-9]+)') AS core
  FROM candidates GROUP BY element_id, version
)
INSERT INTO legacy_revision_map
SELECT element_id, version, row_number() OVER (
  PARTITION BY element_id ORDER BY assigned DESC, core::numeric[],
    (split_part(version, '+', 1) !~ '-') ASC, version COLLATE "C"
), assigned FROM labels;

CREATE FUNCTION pg_temp.revision(id text, legacy text) RETURNS integer
LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE answer integer;
BEGIN
  SELECT revision INTO STRICT answer FROM i3x_events.legacy_revision_map
    WHERE element_id = id AND legacy_version = legacy;
  RETURN answer;
END $$;

ALTER TABLE declaration_version DROP CONSTRAINT declaration_version_event_type_id_version_fkey;
ALTER TABLE event_log DROP CONSTRAINT event_log_event_type_id_event_version_fkey;
ALTER TABLE event_type_version DROP CONSTRAINT event_type_version_base_element_id_base_version_fkey;
ALTER TABLE event_type_version
  ALTER COLUMN version TYPE integer USING pg_temp.revision(element_id, version),
  ALTER COLUMN base_version TYPE integer USING pg_temp.revision(base_element_id, base_version),
  ADD CHECK (version > 0),
  ADD FOREIGN KEY (base_element_id, base_version) REFERENCES event_type_version MATCH FULL;
ALTER TABLE declaration_version
  ALTER COLUMN version TYPE integer USING pg_temp.revision(event_type_id, version),
  ADD FOREIGN KEY (event_type_id, version) REFERENCES event_type_version;
ALTER TABLE event_log
  ALTER COLUMN event_version TYPE integer USING pg_temp.revision(event_type_id, event_version),
  ADD FOREIGN KEY (event_type_id, event_version) REFERENCES event_type_version;
UPDATE publication_receipt SET original_request = jsonb_set(original_request, '{eventType,version}',
  to_jsonb(pg_temp.revision(original_request #>> '{eventType,elementId}', original_request #>> '{eventType,version}')));

-- Only rewrite the typeVersions selector. User payloads and predicate values
-- may contain arbitrary strings that resemble legacy schema version labels.
CREATE FUNCTION pg_temp.convert_filter(f jsonb, canonical boolean) RETURNS jsonb
LANGUAGE sql STABLE STRICT AS $$
  SELECT CASE WHEN NOT f ? 'typeVersions' THEN f ELSE jsonb_set(f, '{typeVersions}', COALESCE((
    SELECT jsonb_agg(jsonb_set(ref, '{version}', to_jsonb(rev))
      ORDER BY CASE WHEN canonical THEN ref->>'elementId' END COLLATE "C",
               CASE WHEN canonical THEN rev END, ordinal)
    FROM jsonb_array_elements(f->'typeVersions') WITH ORDINALITY refs(ref, ordinal)
    CROSS JOIN LATERAL (SELECT pg_temp.revision(ref->>'elementId',ref->>'version') AS rev) mapped
  ), '[]'::jsonb)) END
$$;

-- Match filtering.canonical_dumps (UTF-8, sorted keys, compact separators).
-- Canonical predicate numbers are already stored as tagged decimal strings.
CREATE FUNCTION pg_temp.canonical_text(j jsonb) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
BEGIN
  CASE jsonb_typeof(j)
    WHEN 'object' THEN RETURN (SELECT '{' || COALESCE(string_agg(to_jsonb(key)::text || ':' ||
      pg_temp.canonical_text(value), ',' ORDER BY key COLLATE "C"), '') || '}' FROM jsonb_each(j));
    WHEN 'array' THEN RETURN (SELECT '[' || COALESCE(string_agg(pg_temp.canonical_text(value),
      ',' ORDER BY ordinal), '') || ']' FROM jsonb_array_elements(j) WITH ORDINALITY a(value,ordinal));
    ELSE RETURN j::text;
  END CASE;
END $$;
CREATE TEMP TABLE migrated_filters ON COMMIT DROP AS
  SELECT DISTINCT filter_fingerprint AS old_hash, pg_temp.convert_filter(canonical_filter,true) AS converted
  FROM registration;
ALTER TABLE migrated_filters ADD PRIMARY KEY (old_hash);
ALTER TABLE migrated_filters ADD COLUMN new_hash text;
ALTER TABLE migrated_filters ADD COLUMN resumable boolean;
UPDATE migrated_filters f SET resumable = NOT EXISTS (
  SELECT 1 FROM jsonb_array_elements(f.converted->'typeVersions') pin
  JOIN legacy_revision_map m ON m.element_id=pin->>'elementId' AND m.revision=(pin->>'version')::int
  WHERE NOT m.previously_assigned
);
UPDATE migrated_filters SET new_hash = encode(sha256(convert_to(pg_temp.canonical_text(converted),'UTF8')),'hex');
UPDATE registration r SET canonical_filter=f.converted, filter_fingerprint=f.new_hash,
  wire_filter=pg_temp.convert_filter(r.wire_filter,false),
  status=CASE WHEN NOT f.resumable AND r.status='active' THEN 'gap' ELSE r.status END
  FROM migrated_filters f WHERE f.old_hash=r.filter_fingerprint;
-- Standalone token records have no copy of their original selector. Expire
-- unverifiable resumes and historical snapshots explicitly. Preserve all issued
-- positions and registered consumption tokens whose filter can be reconstructed.
UPDATE cursor_token t SET expires_at=LEAST(COALESCE(expires_at,now()),now())
  WHERE purpose IN ('snapshot','page') OR NOT EXISTS
  (SELECT 1 FROM migrated_filters f WHERE f.old_hash=t.filter_fingerprint AND f.resumable);
UPDATE cursor_token t SET filter_fingerprint=f.new_hash FROM migrated_filters f
  WHERE t.purpose='consumption' AND t.filter_fingerprint=f.old_hash;
COMMIT;
