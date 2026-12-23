CREATE OR REPLACE TABLE workspace.raw.inspections_history AS
SELECT *,
       to_date(left(record_date, 10)) AS valid_from,
       CAST(NULL AS DATE)             AS valid_to,     -- when did this version end?
       true                           AS is_current    -- true or false?
FROM workspace.raw.inspections_prepared;