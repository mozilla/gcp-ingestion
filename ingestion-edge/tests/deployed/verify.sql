-- Verify request handling for a run.sh run. Set run to the printed RUN id.
-- payload_bytes_raw keeps x_forwarded_for as received; the decoder removes it
-- after the geo lookup, so payload_bytes_error only has the resulting geo.
-- Every case should resolve to the same location (the tester's), and the
-- spoofed IP 203.0.113.99 must not appear. Documentation range IPs have no geo,
-- so geo would be missing if a spoofed or client-supplied IP had been used.
DECLARE run STRING DEFAULT 'edge-YYYYMMDD-HHMM';

WITH raw AS (
  SELECT
    SPLIT(x_debug_id, '/')[SAFE_OFFSET(1)] AS test_case,
    COUNT(*) AS received,
    LOGICAL_AND(NOT REGEXP_CONTAINS(IFNULL(x_forwarded_for, ''), r'203\.0\.113\.99')) AS no_spoofed_ip,
    ANY_VALUE(x_forwarded_for) AS x_forwarded_for
  FROM
    `moz-fx-data-shar-nonprod-efed.payload_bytes_raw.telemetry`
  WHERE
    DATE(submission_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    AND STARTS_WITH(x_debug_id, CONCAT(run, '/'))
  GROUP BY
    test_case
),
decoded AS (
  -- deduplicated by document id, so repeated requests count once
  SELECT
    SPLIT(x_debug_id, '/')[SAFE_OFFSET(1)] AS test_case,
    COUNT(*) AS decoded_rows,
    ARRAY_AGG(DISTINCT CONCAT(IFNULL(geo_country, '?'), '/', IFNULL(geo_city, '?'))) AS locations
  FROM
    `moz-fx-data-shar-nonprod-efed.payload_bytes_error.telemetry`
  WHERE
    DATE(submission_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    AND STARTS_WITH(x_debug_id, CONCAT(run, '/'))
  GROUP BY
    test_case
),
expected AS (
  -- the most common location in the run is the tester's
  SELECT
    APPROX_TOP_COUNT(location, 1)[OFFSET(0)].value AS location
  FROM
    decoded,
    UNNEST(locations) AS location
)
SELECT
  test_case,
  received,
  decoded_rows,
  IFNULL(no_spoofed_ip, FALSE)
  AND ARRAY_LENGTH(locations) = 1
  AND locations[OFFSET(0)] = expected.location
  AND NOT STARTS_WITH(expected.location, '?') AS pass,
  ARRAY_TO_STRING(locations, ', ') AS location,
  x_forwarded_for
FROM
  raw
FULL JOIN
  decoded
USING
  (test_case)
CROSS JOIN
  expected
ORDER BY
  test_case;
