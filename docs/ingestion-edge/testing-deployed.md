# Testing a Deployed Edge

Checks for changes that affect how requests reach the edge or how the edge and
decoder handle them, for example the CDN in front of the edge, the load
balancer, the nginx sidecar, header handling, or `ParseProxy`. Unit and
integration tests don't cover the full request path.

## Environments

- Stage: `incoming.telemetry.allizom.org`, `download-stats.allizom.org`
- Prod: `incoming.telemetry.mozilla.org` (for comparison only, no test traffic)
- Stage deploys are manual; check `/__version__` before testing. The decoder
  deploys separately.
- Stage runs on fewer pods and nodes than prod, so load results don't carry over.

## Running the Checks

```bash
# status code checks, prints a run id
ingestion-edge/tests/deployed/run.sh -H incoming.telemetry.allizom.org

# compare TLS versions and ciphers with prod
ingestion-edge/tests/deployed/run.sh -T incoming.telemetry.mozilla.org

# same checks over IPv6, if the host has an AAAA record
ingestion-edge/tests/deployed/run.sh -6

# also send requests directly to the origin, bypassing the CDN, and check that
# client IP headers sent there are dropped
ingestion-edge/tests/deployed/run.sh -D <origin host>
```

Run the checks for each host.

For intermittent errors, run low-rate requests with idle gaps around common
idle timeouts (600-620 s) for about 90 minutes; it writes one CSV row per
request, including the CDN node that served it:

```bash
ingestion-edge/tests/deployed/soak.sh -H incoming.telemetry.allizom.org
```

To test a deploy or restart, send requests at a fixed gap while it runs, then
check for lost and duplicated requests with `soak.sql`:

```bash
ingestion-edge/tests/deployed/soak.sh -c 1 -t 900
```

Then set the run id in `ingestion-edge/tests/deployed/verify.sql` and run it to
check client IP and geo handling. It reads `payload_bytes_raw` and
`payload_bytes_error`, which need restricted access. Use `cdn-logs.sql` to check CDN logs for the run.

## Test Requests

- Set `X-Debug-ID: <run>/<case>` on every request to find them in
  `payload_bytes_raw` and `payload_bytes_error`.
- Use an invalid document type, so requests land in `payload_bytes_error` after
  `ParseProxy` and the geo lookups, not in the live tables.
- Force IPv4 (`curl -4`), and test IPv6 separately.
- Set `User-Agent: edge-test/<run>` to find requests in CDN logs.

## Request Path and Headers

- Geo is the tester's location, over HTTPS and plain HTTP.
- A client-supplied `X-Forwarded-For` doesn't change which entry is used.
- A client-supplied `X-Ingestion-Client-IP` is never used, through the CDN or
  sent directly to the origin.
- Routes and methods work: `POST`, `PUT`, `GET /stub/...`, CORS preflight.
- Responses aren't cached.
- Request headers are kept as attributes.
- Compressed, chunked and `Expect: 100-continue` bodies are accepted.
- Error codes are unchanged (413, 404, 405).
- HTTP/1.0, HTTP/1.1 and HTTP/2 work, and IPv6 if offered.
- The longest URLs and headers seen in prod are within the new layer's limits.
- Added latency is small, compared with requests that bypass the new layer.

## Data and Privacy

- Geo matches the tester's location.
- Decoded tables gain no IP address columns.
- New logs are reviewed for IP addresses, URLs and retention before prod.

## TLS and Certificates

- Compare TLS versions and ciphers with prod, weighted by prod `x_lb_tags`.
  For ciphers only prod offers, check that clients using them can fall back,
  e.g. clients preferring `ChaCha20` still get `AES-GCM`.
- Check the certificate chain matches prod, since older clients may not trust
  newer roots.
- Test on the real hostnames. OpenSSL 3 needs `-cipher '...:@SECLEVEL=0'` to
  test TLS 1.0 and 1.1.

## Request Size

- Send bodies up to and just over the size limit, uncompressed and compressed.
- Send slow uploads (`curl --limit-rate`) to check timeouts.

## Logs

- Every test request shows up in the new logs (`cdn-logs.sql`).
- Estimate log volume from the average row size and prod requests per day, and
  include ingestion cost, not only storage.
- Decide on sampling, e.g. all errors and flagged requests plus a share of the
  rest, and drop fields nobody uses.

## Deploys and Failures

- Run `soak.sh -c 1` during a deploy and a pod restart: no errors, no lost or
  duplicated requests.
- Check what clients get when the origin is down or slow, since clients only
  retry on some status codes, and whether failed requests are retried.
- Test the rollback, e.g. pointing DNS back, and how long it takes.

## Load

- Compare per-pod throughput and latency with and without the change.
- Use a realistic mix of sizes, namespaces and compression with synthetic
  payloads.
- Generate load from cloud VMs; `ingestion-edge/tests/load` can be reused.

## Monitoring and Alerts

- Monitoring and alerts cover any new layer before prod traffic uses it.
- Certificate expiry is monitored.

## Rules

- Base rate limits on per-client request rates in prod, allowing for bursts at
  shutdown and many clients sharing one IP.
- Check how telemetry clients are classified before blocking anything.
- Review rules in log mode on prod traffic first.
- Keep thresholds, exceptions and test payloads out of public docs.
