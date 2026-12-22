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
