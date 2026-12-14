-- Completeness and size of CDN request logs for a run.sh run, to estimate log
-- volume and decide on sampling. Set the log table, add a filter on its
-- partition column to limit the scan, and set the values printed by run.sh.
DECLARE run STRING DEFAULT 'edge-YYYYMMDD-HHMM';
DECLARE requests_sent INT64 DEFAULT 0;     -- printed by run.sh
DECLARE requests_per_day INT64 DEFAULT 0;  -- prod requests per day, e.g. from the load balancer
DECLARE retention_days INT64 DEFAULT 90;

WITH log_rows AS (
  SELECT
    BYTE_LENGTH(TO_JSON_STRING(t)) AS row_bytes
  FROM
    `PROJECT.DATASET.TABLE` AS t
  WHERE
    CONTAINS_SUBSTR(TO_JSON_STRING(t), CONCAT('edge-test/', run))
)
SELECT
  COUNT(*) AS rows_logged,
  requests_sent,
  requests_sent - COUNT(*) AS rows_missing,
  ROUND(AVG(row_bytes)) AS avg_row_bytes,
  -- approximate, JSON size is close to but not the same as stored size
  ROUND(AVG(row_bytes) * requests_per_day / 1e9, 1) AS gb_per_day,
  ROUND(AVG(row_bytes) * requests_per_day * retention_days / 1e12, 2) AS tb_retained
FROM
  log_rows;
