# Decoder Service Specification

This document specifies the behavior of the service that decodes messages
in the Structured Ingestion pipeline.

## Deployment topology

Decoder runs as one Dataflow job per (pipeline family, input topic). Each pipeline
family has its own `<family>-raw`, `<family>-decoded`, and `<family>-error` topics:
`telemetry` (legacy Firefox telemetry), `structured` (Glean and other structured pings),
and `stub_installer`. The `structured` family has two more input topics, each served
by its own decoder job: `structured-logging` (`--logIngestionEnabled=true`) and
`structured-direct` (`--directPubsubEnabled=true`). Jobs are defined in
[cloudops-infra projects/beam](https://github.com/mozilla-services/cloudops-infra/tree/master/projects/beam)
and topics in
[cloudops-infra projects/data-shared](https://github.com/mozilla-services/cloudops-infra/tree/master/projects/data-shared).

## Ingestion sources

Each decoder instance accepts one input wire format, selected at deploy time via the
`--logIngestionEnabled` and `--directPubsubEnabled` flags (defaulting to Edge if neither
is set). The two flags are mutually exclusive; setting both causes the job to
fail at startup:

- Edge (HTTP) - default, messages from `ingestion-edge`. See
  [Edge Service PubSub Message Schema](edge_service_specification.md#pubsub-message-schema).
- Cloud Logging (LogEntry) - enabled with `--logIngestionEnabled=true`.
  Glean publishers log to stdout, Cloud Logging Sink ships
  LogEntry-wrapped messages to `structured-logging`.
- Direct Pub/Sub - enabled with `--directPubsubEnabled=true`. Server-side
  publishers write Glean ping JSON (optionally gzipped) as message body, with
  ping metadata fields as message attributes. Required attributes:
  `document_namespace`, `document_type`, `document_version`, `document_id`;
  messages missing any of these are routed to the error topic. Optional
  attributes: `user_agent`, `x_forwarded_for`. `x_forwarded_for` should hold
  only the client IP; if it has more than one entry, the decoder drops the
  last two as load balancer IPs. `submission_timestamp` is stamped by the
  decoder from Pub/Sub's publishTime if not already set, so an existing
  value is preserved on replay.

## Data Flow

1. Consume messages from the job's input Pub/Sub topic (see [Deployment
   topology](#deployment-topology))
1. Deduplicate message by `uri` (which generally contains `docId`); see
   [Deduplication](#deduplication)
   - Disabled for stub-installer, which does not include a UUID in the URI
1. Perform GeoIP lookup and drop `x_forwarded_for` and `remote_addr` and
   optionally `geo_city` based on population
   - If `x_ingestion_client_ip` is a valid IP (request came through the Fastly
     WAF), every `x_forwarded_for` entry after the last occurrence of that IP
     is removed; if the IP is not in `x_forwarded_for`, the last entry is
     removed and the client IP appended. `geoip_skip_entries` from the pipeline
     metadata then drops further trailing entries, and `x_ingestion_client_ip`
     is removed
   - Also performs an ISP lookup to populate `isp_name`, `isp_organization`,
     and `isp_db_version` from the client IP
1. Parse the `uri` attribute to determine document type, etc.
1. Decode the body from base64, optionally decompress, reject payloads larger
   than 8 MB, and parse as JSON
1. Scrub the message, checking the content against a list of known signatures
   that should cause the message to be dropped as toxic, sent to error output,
   or to have specific fields redacted
1. Validate the schema of the body
1. Extract user agent information and drop `user_agent`
1. Normalize attributes (`normalized_channel`, `normalized_os`, etc.)
1. Sanitize metadata based on per-document type configuration
1. Add metadata fields to message
1. Write message to the job's PubSub decoded topic (`<family>-decoded`)

### Implementation

The above steps are executed as a single Apache Beam pipeline that can accept either
streaming input from Pub/Sub or batch input from Cloud Storage. The same pipeline runs
as multiple Dataflow jobs in production, one per (pipeline family, input topic),
parameterized by topic arguments and the `--logIngestionEnabled` /
`--directPubsubEnabled` flags.

### Decoding Errors

All messages that are rejected at any step of the Data Flow above will be
forwarded to a PubSub error topic for backfill and monitoring purposes.

#### Error message schema

The message that failed decoding, with several additional attributes:

```
...
required group attributes {
  ...
  required string error_type    // example: "schema"
  required string error_message // example: "message did not match json schema for <namespace>/<docVersion>/<docType>"
  required string exception_class // example: "java.lang.RuntimeException"
  required string stack_trace
  optional string stack_trace_cause_1
  optional string stack_trace_cause_2
  optional string stack_trace_cause_3
  optional string stack_trace_cause_4
  optional string stack_trace_cause_5
}
```

### Raw message schema

See [Edge Service PubSub Message Schema](edge_service_specification.md#pubsub-message-schema).

### Decoded message metadata schema

Decoded messages published to Pub/Sub will contain the following attributes:

```
required group attributes {
  ...
  required string document_version           // from uri for non-Telemetry, from message for Telemetry
  required string document_id                // from uri
  required string document_namespace         // from uri
  required string document_type              // from uri
  optional string app_name                   // from uri for Telemetry
  optional string app_version                // from uri for Telemetry
  optional string app_update_channel         // from uri for Telemetry
  optional string app_build_id               // from uri for Telemetry
  optional string geo_country                // from geoip lookup
  optional string geo_subdivision1           // from geoip lookup
  optional string geo_subdivision2           // from geoip lookup
  optional string geo_dma_code               // from geoip lookup
  optional string geo_db_version             // from geoip lookup
  optional string client_compression         // from payload decompression
  optional string geo_city                   // from geoip lookup
  optional string isp_name                   // from geoip isp lookup
  optional string isp_organization           // from geoip isp lookup
  optional string isp_db_version             // from geoip isp lookup
  required string submission_timestamp       // from edge metadata
  optional string date                       // header from client
  optional string dnt                        // header from client
  optional string x_pingsender_version       // header from client
  optional string x_debug_id                 // header from client
  optional string x_foxsec_ip_reputation     // header from iprepd
  optional string x_lb_tags                  // header from load balancer
  optional string x_source_tags              // header from client
  optional string x_telemetry_agent          // header from client
  optional string user_agent_browser         // from user_agent
  optional string user_agent_browser_version // from user_agent
  optional string user_agent_os              // from user_agent
  optional string user_agent_os_version      // from user_agent
  optional string normalized_app_name        // based on parsed json payload
  optional string normalized_channel         // based on parsed json payload or URI
  required string normalized_country_code    // from geoip lookup
  optional string normalized_os              // based on parsed json payload
  optional string normalized_os_version      // based on parsed json payload
  optional string sample_id                  // based on parsed json payload
}
```

Many of these fields are also injected into the JSON payload either at the top
level or nested inside a `metadata` object. The schema for injected metadata
is maintained under the [`metadata` namespace in `mozilla-pipeline-schemas`](https://github.com/mozilla-services/mozilla-pipeline-schemas/tree/dev/schemas/metadata).

## Other Considerations

### Message Acks

Messages should only be acknowledged in the PubSub raw topic subscription after
delivery to either a decoded topic or the error topic.

If this is not possible then any time a message is not successfully delivered
to PubSub it should by treated as lost data and the appropriate time window
will be backfilled from Cloud Storage in batch mode, and appropriate steps will
be taken downstream to handle the backfill.

Deployments should always terminate functional pipelines using the `drain`
method, to ensure ack'd messages are fully delivered.

### Deduplication

The Decoder uses Dataflow's built-in Pub/Sub deduplication when reading its
input. The attribute is set at deploy time with `--pubsubIdAttribute`
(`uri` for Edge input). This is not the Redis-based deduplication, which was
removed in 2021.

Each `uri` will be allowed through "at least once". A message is dropped as a
duplicate if a message with the same `uri` was already received within the
deduplication window. We assume that each `uri` contains a UUID that uniquely
identifies the document.
"Exactly once" semantics can be applied to derived data sets using SQL in
BigQuery, and GroupByKey in Beam and Spark.

Note that deduplication is only provided with a "best effort" quality of service
using a 10 minute window. Further deduplication happens downstream in BigQuery:
`copy_deduplicate` copies each day from the `*_live` tables to the `*_stable`
tables and keeps one row per `document_id`.
