# Live Sink Service Specification

This document specifies the behavior of the service that delivers decoded
messages into BigQuery.

## Data Flow

Consume messages from a PubSub topic or Cloud Storage location or BigQuery table
and insert them into BigQuery. Send errors to another configurable location.

### Implementation

This was originally executed as an Apache Beam job. For loading messages from
PubSub into BigQuery, that job is deprecated and has been replaced by
`ingestion-sink`, a custom Java application running on GKE, which is now the
production implementation (merges to `main` are deployed automatically via
Argo CD). `ingestion-sink` is configured entirely via
environment variables; see the [ingestion-sink documentation](../ingestion-sink/index.md).
Its behavior is selected through `OUTPUT_FORMAT` and `OUTPUT_TABLE`:
`OUTPUT_FORMAT=payload` is used for `*_live` tables, `raw` (the default) is used
for `payload_bytes_raw.*` tables, and `decoded` is currently unused.

### Configuration

Require configuration for:

- The input PubSub topic, Cloud Storage location, or BigQuery table
  (`ingestion-sink` supports PubSub input only)
- The route map from PubSub message attributes to output BigQuery table
  (in `ingestion-sink`, `OUTPUT_TABLE` with `${attribute}` placeholders such
  as `${document_namespace}.${document_type}`; attribute values have `-`
  converted to `_`, `document_namespace` and `document_type` are snake-cased,
  and a message missing a referenced attribute fails with
  `IllegalArgumentException`)
- The error output PubSub topic, Cloud Storage location, or BigQuery table

Accept optional configuration for:

- The fallback output PubSub topic for messages with no route
- The output mode for BigQuery, default to `streaming`
- List of document types to opt in to streaming when running in `mixed`
  output mode
- List of document types to opt in to strict schema validation via
  `STRICT_SCHEMA_DOCTYPES`, dropping unknown fields instead of placing them
  in `additional_properties`
- The triggering frequency for writing to BigQuery, when output mode is
  `file_loads`

In `ingestion-sink`, `file_loads` mode writes `.ndjson` files to Cloud Storage
and publishes a notification per blob to PubSub. Separate sink instances
consume the notifications and run BigQuery load jobs. `mixed` mode uses both
streaming inserts and load jobs and requires `OUTPUT_BUCKET`; it uses
`OUTPUT_TOPIC` for notifications if set, otherwise each instance submits its own
load jobs.

Load job blobs are deleted after loading (the delete mode is `always` or
`onSuccess`), and the Cloud Storage bucket is expected to have a 7-day
expiration policy.

### Coerce Types

Reprocess the JSON payload in each message to match the schema of the
destination table found in BigQuery as codified by the
[`jsonschema-transpiler`](https://github.com/mozilla/jsonschema-transpiler).

Support the following logical transformations:

- Transform key names to replace `-` and `.` with `_`
- Transform key names beginning with a number by prefixing with `_`
- Transform map types to arrays of key/value maps when the destination
  field is a repeated `STRUCT<key, value>`
- Transform complex types to JSON strings when the destination field
  in BigQuery expects a string

In `ingestion-sink`, coercion and `additional_properties` are implemented by
`PubsubMessageToObjectNode` when `OUTPUT_FORMAT=payload`. Schemas are read from
`SCHEMAS_LOCATION` (a gzipped tar of BigQuery schemas) if it is set, and
otherwise from the destination table through the BigQuery API.

### Accumulate Unknown Values As `additional_properties`

Accumulate values that are not present in the destination BigQuery table
schema and inject as a JSON string into the payload as `additional_properties`.
This should make it possible to backfill a new column by using JSON operators
in the case that a new field was added to a ping in the client before being
added to the relevant JSON schema.

Unexpected fields should never cause the message to fail insertion.

### Errors

Send all messages that trigger an error described below to the error output.

Handle any exceptions when routing and decoding messages by returning them in a
separate `PCollection`. We detect messages that are too large to send to
BigQuery and route them to error output by raising a `PayloadTooLarge` exception.

Errors when writing to BigQuery via streaming inserts are returned as a
`PCollection` via the `getFailedInserts` method.
Use `InsertRetryPolicy.retryTransientErrors` when writing to BigQuery so that
retries are handled automatically and all errors returned are non-transient.

In `ingestion-sink`, streaming inserts use `insertAll` with
`setIgnoreUnknownValues(true)` and `setSkipInvalidRows(true)`, and per-row
errors are thrown as `BigQueryErrors`.

#### Error Message Schema

Always include the error attributes specified in the [Decoded Error Message
Schema](decoder_service_specification.md#error-message-schema).

Encode errors received as type `TableRow` as JSON in the payload of a
`PubsubMessage`, and add error attributes.

Do not modify errors received as type `PubsubMessage` except to add error
attributes.

## Other Considerations

### Message Acks

Acknowledge messages in the PubSub topic subscription only after successful
delivery to an output. Only deliver messages to a single output.
