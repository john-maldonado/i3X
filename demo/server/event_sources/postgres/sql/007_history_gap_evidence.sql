-- Retain acceptance-time context for exact gap matching when infrastructure
-- trims a prefix. The durable receipt already holds the original envelope.
BEGIN;
SET LOCAL search_path = i3x_events, public;
ALTER TABLE publication_receipt ADD COLUMN trimmed_related_ids text[];
CREATE FUNCTION remember_trimmed_context() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  UPDATE i3x_events.publication_receipt SET trimmed_related_ids = OLD.related_element_ids
    WHERE event_id = OLD.event_id;
  RETURN OLD;
END $$;
CREATE TRIGGER capture_trimmed_context BEFORE DELETE ON event_log
  FOR EACH ROW EXECUTE FUNCTION remember_trimmed_context();
COMMIT;
