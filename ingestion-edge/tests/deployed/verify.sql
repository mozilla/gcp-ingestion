-- Verify request handling for a run.sh run. Set run to the printed RUN id.
-- Every case should end with the same client IP (the tester's) in
-- x_forwarded_for, and the spoofed IP 203.0.113.99 must not appear.
DECLARE run STRING DEFAULT 'edge-YYYYMMDD-HHMM';

WITH requests AS (
  SELECT
    SPLIT(x_debug_id, '/')[SAFE_OFFSET(1)] AS test_case,
    x_forwarded_for,
    ARRAY_REVERSE(SPLIT(REPLACE(x_forwarded_for, ' ', ''), ','))[SAFE_OFFSET(0)] AS client_ip,
    geo_country,
    geo_city
  FROM
    `moz-fx-data-shar-nonprod-efed.payload_bytes_error.telemetry`
  WHERE
    DATE(submission_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    AND STARTS_WITH(x_debug_id, CONCAT(run, '/'))
),
expected AS (
  -- the most common client IP in the run is the tester's
  SELECT APPROX_TOP_COUNT(client_ip, 1)[OFFSET(0)].value AS client_ip FROM requests
)
SELECT
  test_case,
  COUNT(*) AS n,
  LOGICAL_AND(
    requests.client_ip = expected.client_ip
    AND NOT REGEXP_CONTAINS(IFNULL(x_forwarded_for, ''), r'203\.0\.113\.99')
  ) AS pass,
  ANY_VALUE(requests.client_ip) AS client_ip,
  ANY_VALUE(x_forwarded_for) AS x_forwarded_for,
  ANY_VALUE(geo_country) AS geo_country,
  ANY_VALUE(geo_city) AS geo_city
FROM
  requests
CROSS JOIN
  expected
GROUP BY
  test_case
ORDER BY
  test_case;
