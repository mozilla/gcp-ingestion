# Decoder Job

A job for normalizing ingestion messages. Defined in the `com.mozilla.telemetry.Decoder` class ([source](https://github.com/mozilla/gcp-ingestion/blob/main/ingestion-beam/src/main/java/com/mozilla/telemetry/Decoder.java)).

## Pipeline

The Decoder is a single Beam pipeline, configured per Dataflow instance, that reads
one input topic. The input wire format is selected at deploy time by two mutually
exclusive flags; `Edge` is the default when neither is set:

- **Edge** (default, no flag) - pings delivered over HTTP by `ingestion-edge`.
- `--logIngestionEnabled=true` - Glean server-side pings wrapped in Cloud Logging
  `LogEntry` messages (the `structured-logging` input).
- `--directPubsubEnabled=true` - structured pings published directly to Pub/Sub by
  server-side producers.

See the [decoder service specification](../architecture/decoder_service_specification.md)
for the ingestion sources and wire formats in more detail.

## Transforms

These transforms are currently executed against each message in roughly the order
below, except that Parse URI is applied first without failures, and its failures are
added later, after the geo lookup steps.

### Parse Proxy

Parse Proxy and the geo lookups run before any message can reach the error output, so
that IP addresses are removed from error messages (see issue 1096).

1. Remove the last two values from `x_forwarded_for` (a Google load balancer IP added by nginx,
   and a forwarding rule IP added by the Google load balancer)
1. If the `x_ingestion_client_ip` attribute is present and is an IP address, the request came
   through the Fastly WAF: remove every value after the last occurrence of
   `x_ingestion_client_ip` (the Fastly edge and, with shielding, shield IPs). If it isn't in
   `x_forwarded_for`, remove the last value and append it. Messages are counted as
   `fastly_path` or `direct_path`, with additional counters:
   - `fastly_path_client_ip_not_in_xff`: `x_ingestion_client_ip` wasn't in `x_forwarded_for`,
     which is expected for plain HTTP requests since Fastly only appends the client IP for TLS
     connections
   - `fastly_path_invalid_client_ip`: `x_ingestion_client_ip` wasn't an IP address and was
     ignored, so the message was handled as `direct_path`
   - only our WAF sets `X-Ingestion-Client-IP`; clients sending directly to the load balancer
     could set it themselves, which only affects geo and ISP lookups for their own submissions
1. Remove a further `geoip_skip_entries` values if the pipeline metadata for the
   document type sets it
   - note: for apps behind a Fastly service that uses a shield POP, the number of Fastly
     hops isn't fixed. A client whose nearest POP is the shield POP connects to it directly,
     so only one Fastly IP is added and `geoip_skip_entries: 2` drops the real client IP.
     Keep this in mind when adding new apps that proxy telemetry
1. Count OHTTP monitoring metrics based on the `uploader_capabilities` in the pipeline
   metadata for the document type:
   - `ohttp_declared`: the ping declares the `ohttp` uploader capability
   - `ohttp_declared_direct_submission`: the ping declares the `ohttp` capability but
     still carries `user_agent`
1. Remove the `x_ingestion_client_ip` and `remote_addr` attributes

### GeoIsp Lookup

1. Skip the message if the `isp_name` attribute is already present
1. Extract `ip` from the `x_forwarded_for` attribute
   - use the last value (the immediate sending client IP), unlike GeoIP Lookup below
1. Set `isp_db_version` to the build date of the configured `GeoIP2-ISP.mmdb`; this is
   set whenever `x_forwarded_for` is present, even if the steps below fail
1. Execute the following steps until one fails and ignore the exception
   1. Parse `ip` using `InetAddress.getByName`
   1. Lookup `ip` in the configured `GeoIP2-ISP.mmdb`
   1. Extract `isp` as `isp_name` and `organization` as `isp_organization`
1. Remove any `null` values added to attributes

This step does not remove `x_forwarded_for`; that happens in GeoIP Lookup.

### GeoIP Lookup

1. Skip the message if the `geo_country` attribute is already set (e.g. when reprocessing
   from error output)
1. Extract `ip` from the `x_forwarded_for` attribute
   - use the third-to-last value (since the second-to-last value is a forwarding rule IP added by
     Google load balancer, and the last value is a Google load balancer IP added by nginx)
1. Set `geo_db_version` to the build date of the configured `GeoIP2City.mmdb`; this is
   set whenever `x_forwarded_for` is present, even if the steps below fail
1. Execute the following steps until one fails and ignore the exception
   1. Parse `ip` using `InetAddress.getByName`
   1. Lookup `ip` in the configured `GeoIP2City.mmdb`
   1. Extract `country.iso_code` as `geo_country`
   1. Extract `city.name` as `geo_city` if `cities15000.txt` is not configured
      or `city.geo_name_id` is in the configured `cities15000.txt`, and under the
      same condition extract `location.metro_code` as `geo_dma_code`
   1. Extract `subdivisions[0].iso_code` as `geo_subdivision1`
   1. Extract `subdivisions[1].iso_code` as `geo_subdivision2`
1. Remove the `x_forwarded_for` and `remote_addr` attributes
1. Remove any `null` values added to attributes

### Parse URI

Attempt to extract attributes from `uri`, on failure send messages to the
configured error output.

### Decompress

Attempt to decompress payload with gzip, on failure pass the message through
unmodified.

### Extract IP From LogEntry

Only with `--logIngestionEnabled=true`. Move `jsonPayload.Fields.ip_address` into the
`x_forwarded_for` attribute and remove it from the payload. Messages that already have
`submission_timestamp` or `x_forwarded_for` are skipped. The GeoIsp and GeoIP lookups are
then run again on the result.

### Stamp Submission Timestamp

Only with `--directPubsubEnabled=true`.

1. Require the `document_namespace`, `document_type`, `document_version` and `document_id`
   attributes; messages missing any of them are routed to the error output
1. If `submission_timestamp` is absent, set it from the Pub/Sub publish time

### Limit Payload Size

Limit the payload size to 8 MB; failures are routed to the error output.

### Parse Payload

1. Parse the message body as a `UTF-8` encoded JSON payload
1. Drop specific fields or entire messages that match a specific set of signatures
   for toxic data that we want to make sure we do not store
   - Maintain counter metrics for each type of dropped message
1. Validate the payload structure based on the JSON schema for the specified
   document type
   - Invalid messages are routed to error output
1. Extract some additional attributes such as `client_id` and `os_name`
   based on the payload contents

### Parse User Agent

Attempt to extract browser, browser version, and os from the `user_agent`
attribute, drop any nulls, and remove `user_agent` from attributes.

### Sanitize Attributes

Truncate `submission_timestamp` to the `submission_timestamp_granularity` set in the
pipeline metadata for the document type, and apply any `override_attributes` (set or
remove attributes) from the pipeline metadata.

### Write Metadata Into the Payload

Add a nested `metadata` field and several `normalized_*` attributes into the
payload body.

## Executing

Decoder jobs are executed the [same way as sink jobs](../sink-job/#executing)
but with a few extra flags:

- `-Dexec.mainClass=com.mozilla.telemetry.Decoder`
  - For Dataflow Flex Templates, change the `docker-compose` build argument to
    `--build-arg FLEX_TEMPLATE_JAVA_MAIN_CLASS=com.mozilla.telemetry.Decoder`
- `--geoCityDatabase=/path/to/GeoIP2-City.mmdb` (required)
- `--geoCityFilter=/path/to/cities15000.txt` (optional)
- `--geoIspDatabase=/path/to/GeoIP2-ISP.mmdb` (required)

To download the [GeoLite2 database](https://dev.maxmind.com/geoip/geoip2/geolite2/),
you need to [register for a MaxMind account](https://www.maxmind.com/en/geolite2/signup)
to obtain a license key. After generating a new license key, set `MM_LICENSE_KEY` to
your license key.

There is no free GeoLite2 edition of the ISP database (`GeoIP2-ISP` is a paid MaxMind
product), so `bin/download-geolite2` does not fetch it. For local testing, use the test
database at `src/test/resources/ispDB/GeoIP2-ISP-Test.mmdb`.

Example:

```bash
# create a test input file
mkdir -p tmp/
echo '{"payload":"dGVzdA==","attributeMap":{"remote_addr":"63.245.208.195"}}' > tmp/input.json

# Download `cities15000.txt`, `GeoLite2-City.mmdb`, and `schemas.tar.gz`
./bin/download-cities15000
./bin/download-schemas

export MM_LICENSE_KEY="Your MaxMind License Key"
./bin/download-geolite2


# do geo lookup on messages to stdout
./bin/mvn compile exec:java -Dexec.mainClass=com.mozilla.telemetry.Decoder -Dexec.args="\
    --geoCityDatabase=GeoLite2-City.mmdb \
    --geoCityFilter=cities15000.txt \
    --geoIspDatabase=src/test/resources/ispDB/GeoIP2-ISP-Test.mmdb \
    --schemasLocation=schemas.tar.gz \
    --inputType=file \
    --input=tmp/input.json \
    --outputType=stdout \
    --errorOutputType=stderr \
"

# check the DecoderOptions help page for options specific to Decoder
./bin/mvn compile exec:java -Dexec.args=--help=DecoderOptions
"
```
