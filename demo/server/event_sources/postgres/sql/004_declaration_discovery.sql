-- Indexed object-centric discovery for explicitly associated and inherited declarations.
BEGIN;
SET LOCAL search_path = i3x_events, public;

CREATE INDEX declaration_references_gin
  ON declaration USING gin (references_json jsonb_path_ops);
CREATE INDEX declaration_instance_element
  ON declaration (instance_element_id)
  WHERE instance_element_id IS NOT NULL;

COMMIT;
