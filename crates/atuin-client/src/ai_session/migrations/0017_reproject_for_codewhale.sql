-- Builds before Codewhale read its records as an unknown harness (`HarnessKind::Unknown`), and a
-- replay never rewrites a row it already has. Remove only the Unknown sessions and reset the
-- ai-session watermark for the hosts that had them, so the next reprojection replays those series
-- and rebuilds those rows as Codewhale without clearing every other host's projection.
UPDATE projection_state
SET search_index_ready = 0
WHERE id = 0 AND EXISTS (SELECT 1 FROM sessions WHERE harness = 0);

DELETE FROM reproject_watermark
WHERE tag = 'ai-session'
  AND host IN (
      SELECT host_id FROM sessions WHERE harness = 0 AND host_id IS NOT NULL
      UNION
      SELECT i.value
      FROM messages m
      JOIN interned i ON i.id = m.host
      WHERE m.session IN (SELECT id FROM sessions WHERE harness = 0)
  );

DELETE FROM msg_meta WHERE session IN (SELECT id FROM sessions WHERE harness = 0);
DELETE FROM session_terms WHERE session IN (SELECT id FROM sessions WHERE harness = 0);
DELETE FROM messages WHERE session IN (SELECT id FROM sessions WHERE harness = 0);
DELETE FROM calls
WHERE (harness, session_id) IN (SELECT harness, session_id FROM sessions WHERE harness = 0);
DELETE FROM regrouped WHERE session IN (SELECT id FROM sessions WHERE harness = 0);
DELETE FROM sessions WHERE harness = 0;

UPDATE projection_state SET generation = generation + 1 WHERE id = 0;