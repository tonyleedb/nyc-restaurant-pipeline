MERGE INTO workspace.raw.inspections_history AS h
USING workspace.raw.inspections_prepared AS t
  ON h.record_key = t.record_key AND h.is_current
WHEN MATCHED AND t.row_hash <> h.row_hash THEN
  UPDATE SET valid_to = t.record_date, is_current = false
WHEN NOT MATCHED BY SOURCE AND h.is_current THEN
  UPDATE SET valid_to = DATE'2026-12-23', is_current = false;

INSERT INTO workspace.raw.inspections_history
SELECT t.*, t.record_date,CAST(NULL AS DATE), true
FROM workspace.raw.inspections_prepared AS t
LEFT JOIN workspace.raw.inspections_history AS h
  ON h.record_key = t.record_key AND h.is_current
WHERE h.record_key IS NULL;