-- Lost and duplicated requests for a soak.sh run. Set run to the printed RUN id.
-- Uses payload_bytes_raw, since the decoder removes duplicate document ids.
-- Compare distinct_requests with the number of 200 responses per path and idle
-- time in the CSV (soak.sh prints them at the end): fewer means accepted requests were lost, more means requests that got an
-- error response were still stored. duplicates > 0 means a request was stored
-- more than once, e.g. because it was retried.
DECLARE run STRING DEFAULT 'soak-YYYYMMDD-HHMM';

SELECT
  REGEXP_EXTRACT(x_debug_id, r'/([a-z]+)-\d+') AS path,
  -- idle time before the request, from the -g<seconds> suffix
  CASE
    WHEN SAFE_CAST(REGEXP_EXTRACT(x_debug_id, r'-g(\d+)$') AS INT64) >= 600 THEN '>= 600s'
    WHEN SAFE_CAST(REGEXP_EXTRACT(x_debug_id, r'-g(\d+)$') AS INT64) >= 300 THEN '300-599s'
    ELSE '< 300s'
  END AS idle,
  COUNT(*) AS received,
  COUNT(DISTINCT x_debug_id) AS distinct_requests,
  COUNT(*) - COUNT(DISTINCT x_debug_id) AS duplicates
FROM
  `moz-fx-data-shar-nonprod-efed.payload_bytes_raw.telemetry`
WHERE
  DATE(submission_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
  AND STARTS_WITH(x_debug_id, CONCAT(run, '/'))
GROUP BY
  path,
  idle
ORDER BY
  path,
  idle;
