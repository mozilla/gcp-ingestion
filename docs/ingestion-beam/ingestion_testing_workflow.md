# Ingestion Testing Workflow

The ingestion-beam handles data flow of documents from the edge into various
sinks. You may be interested in standing up a small testing instance to validate
the integration of the various components.

![diagrams/workflow.mmd](../diagrams/workflow.svg)
**Figure**: _An overview of the various components necessary to query BigQuery
against data from a PubSub subscription._

## Setting up the GCS project

Read through [`whd/gcp-quickstart`](https://github.com/whd/gcp-quickstart) for details
about the sandbox environment that is provided by data operations.

- Install the [Google Cloud SDK](https://cloud.google.com/sdk/)
- Navigate to the [Google Cloud Console](https://cloud.google.com/sdk/)
- Create a new project under `firefox.gcp.mozilla.com/dataops/sandbox`
  - `gcloud config set project <PROJECT>`
- Create a PubSub subscription (see `gcp-quickstart/pubsub.sh`)
- Create a GCS bucket
  - `gsutil mb gs://<PROJECT>`
- Enable the [Dataflow API](https://console.cloud.google.com/marketplace/details/google/dataflow.googleapis.com)
- Create a service account and store the key locally

## Bootstrapping schemas from `mozilla-pipeline-schemas`

- Download the latest schemas from `mozilla-pipeline-schemas` using `bin/download-schemas`.
  - This script may also inject testing resources into the resulting archive.
  - A `schemas.tar.gz` will appear in the `ingestion-beam/` directory.
- Copy generated BigQuery schemas using `bin/copy-bq-schemas`.
  - Schemas will be written to `bq-schemas/` with a `.bq` extension
  - Schemas can be generated directly from JSON Schema (requires `jsonschema-transpiler` and `jq`) using `bin/generate-bq-schemas`
  ```
  bq-schemas/
  ├── activity-stream.impression-stats.1.bq
  ├── coverage.coverage.1.bq
  ├── edge-validator.error-report.1.bq
  ├── eng-workflow.bmobugs.1.bq
  ....
  ```
- Update the BigQuery table in the current project using `bin/update-bq-table`.
  - This may take several minutes. Read the script for usage information.
  - **Warning:** the script only runs `bq rm -rf` on the dataset when `OVERWRITE` is set (not with the default `OVERWRITE=0`), so use a dataset that holds nothing you need if you set `OVERWRITE=1`.
  - By default `SKIP_EXISTING=1`, so existing tables are left as-is; set `SKIP_EXISTING=0` to force recreation.
  - All tables are created in a single dataset (`test_ingestion` by default, set via `DATASET`); each document type and version gets its own table named `<namespace>__<doctype>_v<version>`.
- Verify that tables have been updated by viewing the BigQuery console.
- Download a copy of sampled documents using `bin/download-document-sample`
  - This queries `moz-fx-data-shared-prod.monitoring.document_sample_nonprod`, so you need read access to that table.
  - The sample is written to `document_sample.ndjson` by default.
  - Upload this to your project's data bucket e.g. `gs://$PROJECT/data/`

## Building the project

Follow the instructions of the project readme. Here is a quick-reference for a running a job from a set of files in GCS.

> **Note:** The Beam `Sink` job used below for the BigQuery step has been
> replaced by [`ingestion-sink`](../ingestion-sink/index.md), a
> Kubernetes-based app configured via environment variables, which is now the
> canonical path for loading messages from PubSub into BigQuery. The Beam
> command below still works for loading sample files in a sandbox project; see
> [Executing in the `ingestion-sink` docs](../ingestion-sink/index.md#executing)
> to run `ingestion-sink` locally instead.

```bash
# this must be an absolute path
export GOOGLE_APPLICATION_CREDENTIALS=keys.json
PROJECT=$(gcloud config get-value project)
BUCKET="gs://$PROJECT"

path="$BUCKET/data/*.ndjson"

# use local maven instead of the docker container in bin/mvn, otherwise make sure to mount
# credentials into the proper location in the container
mvn compile exec:java -Dexec.args="\
    --runner=Dataflow \
    --project=$PROJECT \
    --autoscalingAlgorithm=NONE \
    --workerMachineType=n1-standard-1 \
    --numWorkers=1 \
    --gcpTempLocation=$BUCKET/tmp \
    --inputFileFormat=json \
    --inputType=file \
    --input=$path\
    --outputType=bigquery \
    --output=$PROJECT:test_ingestion.\${document_namespace}__\${document_type}_v\${document_version} \
    --bqWriteMethod=file_loads \
    --tempLocation=$BUCKET/temp/bq-loads \
    --errorOutputType=file \
    --errorOutput=$BUCKET/error/ \
"
```
