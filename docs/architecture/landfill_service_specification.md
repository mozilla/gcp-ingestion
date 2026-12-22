# Raw Sink Service Specification

This document specifies the behavior of the service that batches raw messages
into long term storage.

## Data Flow

Consume messages from a Google Cloud PubSub topic and write in batches to
BigQuery. Split batches based by time windows based on when they
were retrieved from PubSub. Additionally, split batches when they reach a
certain size, if possible.

### Implementation

Execute this as a custom Java application running on GKE. The current implementation is `ingestion-sink`, which reads
from PubSub and writes to BigQuery; it replaced the Beam job as the production
implementation for loading from PubSub to BigQuery.

### Batch Limits

In `ingestion-sink`, batch splitting is configurable. Defaults:

- `BATCH_MAX_DELAY` 1m, `BATCH_MAX_BYTES` 15 MB, `BATCH_MAX_MESSAGES` 1,000,000
- `STREAMING_BATCH_MAX_DELAY` 1s, `STREAMING_BATCH_MAX_BYTES` 6 MB,
  `STREAMING_BATCH_MAX_MESSAGES` 10,000
- `LOAD_MAX_BYTES` 100 GB, `LOAD_MAX_FILES` 10,000

### Latency

Accept a configuration for batch window size. Deliver batches to BigQuery
within 5 minutes of the batch window closing.

The `ingestion-sink` code comments set total pipeline delay goals of under 1
minute (ideally under 10 seconds) for streamed messages, and under 1 hour
(ideally under 10 minutes) for non-streamed messages.

## Other Considerations

### Message Acks

Only acknowledge messages in the PubSub topic subscription after delivery to
BigQuery.
