CREATE OR REPLACE VIEW workspace.raw.inspections_prepared AS
WITH latest AS (
  SELECT *
  FROM workspace.raw.restaurant_inspections
  WHERE left(record_date, 10) =
        (SELECT max(left(record_date, 10)) FROM workspace.raw.restaurant_inspections)
),
numbered AS (
  SELECT *,
         row_number() OVER (
           PARTITION BY camis, inspection_date, violation_code, inspection_type      -- which columns define "the same row"?
           ORDER BY score DESC    -- which copy gets number 1
         ) AS copy_number            -- your row_number() from last time
  FROM latest
)
SELECT * EXCEPT (copy_number),
       sha2(concat_ws('|',
         camis,
         inspection_date, coalesce(violation_code, '~'), coalesce(inspection_type, '~')                           -- the rest of your key
       ), 256) AS record_key,
       sha2(concat_ws('|',
         coalesce(dba, '~'),
         coalesce(cuisine_description, '~'), 
         coalesce(action, '~'), 
         coalesce(violation_description, '~'), 
         coalesce(critical_flag, '~'), 
         coalesce(score, '~'), 
         coalesce(grade, '~'), 
         coalesce(boro, '~'), 
         coalesce(building, '~'), 
         coalesce(street, '~'), 
         coalesce(zipcode, '~'), 
         coalesce(phone, '~')                           -- other columns worth tracking
       ), 256) AS row_hash
FROM numbered
WHERE copy_number = 1;