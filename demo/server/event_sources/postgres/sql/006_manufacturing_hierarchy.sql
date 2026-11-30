-- Correct the legacy synthetic template for the work-unit instance pump-101.
-- Preserve both public IDs, historical acceptance context and registration filters.
BEGIN;
SET LOCAL search_path = i3x_events, public;
SELECT last_position FROM stream_head WHERE singleton FOR UPDATE;
UPDATE declaration AS t
SET template_for_type_element_id = 'work-unit-type'
FROM event_type AS et
WHERE t.element_id = 'machine-alarm-template'
  AND t.template_for_type_element_id = 'work-center-type'
  AND t.event_type_id = et.element_id AND et.element_id = 'demo.MachineAlarm'
  AND et.namespace_uri = 'urn:i3x:demo:manufacturing' AND et.source_type_id = 'MachineAlarm'
  AND EXISTS (
    SELECT 1 FROM declaration AS d
    WHERE d.element_id = 'pump-101-machine-alarm' AND d.inherited_from = t.element_id
      AND d.instance_element_id = 'pump-101' AND d.event_type_id = et.element_id
  );
COMMIT;
