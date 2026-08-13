# Google Cloud Dataflow: Zero-to-Expert Hands-on Workbook

## How this workbook teaches you

Every module follows **concept → predict → build → observe → break → repair → explain**. The goal is not to memorize console steps. The goal is to understand how Beam describes computation and how Dataflow executes and operates it.

Keep cloud labs short, label everything, and clean up after each session. Commands use placeholders such as `PROJECT_ID`; replace them with your values.

## Mental model first

- **Apache Beam** is the programming model and SDK used to describe a pipeline.
- A **pipeline** is the complete data-processing graph.
- A **PCollection** is a potentially distributed collection; it is not a normal in-memory Python list.
- A **transform** changes one or more PCollections (`Map`, `ParDo`, `GroupByKey`, `CombinePerKey`, and so on).
- A **runner** executes the graph. Use `DirectRunner` locally and `DataflowRunner` on Google Cloud.
- A **Dataflow job** is one running instance of a pipeline on the managed Dataflow service.
- Dataflow chooses execution stages, provisions workers, moves data during shuffle, retries work, and exposes operational metrics.

### Before continuing

Draw this from memory and label which parts are code, data, and execution infrastructure:

```text
source -> PCollection -> transform -> PCollection -> sink
                 Apache Beam pipeline
                        |
                     runner
                        |
              local machine or Dataflow
```

---

## Module 0 — Orientation and baseline (45 minutes)

### Learn

Dataflow provides unified batch and streaming processing and executes Apache Beam pipelines. Common uses include data movement, ETL into BigQuery, streaming analytics, log/sensor processing, and real-time ML feature processing.

### Do

1. Fill in the baseline section of `LEARNING_JOURNAL.md`.
2. Write one example each of a bounded dataset and an unbounded dataset.
3. For each scenario, choose Dataflow, BigQuery SQL, Dataproc, or a simple Cloud Run service and justify the choice:
   - Transform 20 TB of files once.
   - Continuously aggregate Pub/Sub events by five-minute window.
   - Run an existing Spark job unchanged.
   - Execute one SQL aggregation over tables already in BigQuery.

### Checkpoint

Explain why “Dataflow and Apache Beam are the same thing” is incorrect.

---

## Module 1 — Beam primitives (90 minutes)

### Learn

Pipeline graphs are evaluated by a runner. `Map` is a one-input/one-output transform, `FlatMap` may emit zero or many values, and `ParDo` supports richer per-element logic. Keyed aggregation introduces a **shuffle**, moving elements so values with the same key meet at the same logical operation.

### Lab 1: your first local pipeline

Follow the setup in `README.md`, run `pipelines/sales_batch.py`, and inspect every output record.

### Predict before running

1. What are the output records?
2. Is their order guaranteed?
3. Which transform creates key-value pairs?
4. Which transform requires all revenue values for a store to meet?

### Modify

- Add revenue per product.
- Filter out sales below $50 before aggregation.
- Change the input so a numeric conversion fails; read the stack trace and identify the named transform.

### Checkpoint

Explain why adding workers can speed up `Map` work, but a badly distributed key can still bottleneck `CombinePerKey`.

---

## Module 2 — Correct transforms, schemas, and coders (90 minutes)

### Learn

Study `Create`, `Map`, `FlatMap`, `Filter`, `ParDo`, `GroupByKey`, `CombinePerKey`, `CoGroupByKey`, side inputs, schemas, and coders. Prefer combiners over materializing all values yourself. Treat pipeline functions as serializable, retryable operations; avoid relying on mutable global state.

### Lab 2

Add a product reference file containing category data. Enrich each sale with category using:

1. A side input when reference data is small.
2. A keyed join when both datasets are large.

Record when each design is appropriate.

### Deliberate failure

Create one “hot” store key containing 90% of records. Explain why it limits parallelism, then design key fan-out/pre-aggregation.

### Checkpoint

When would `GroupByKey` be less efficient than `CombinePerKey`?

---

## Module 3 — Testing and delivery discipline (2 hours)

### Learn

Separate parsing/business logic from I/O. Use deterministic inputs, `TestPipeline`, and Beam assertions. Build a testing pyramid:

- Unit-test pure functions.
- Test transforms with the Direct Runner.
- Run small integration tests against emulators or controlled GCP resources.
- Run end-to-end tests on Dataflow for runner/infrastructure behavior.

### Lab 3

Run `pytest`. Then add tests for malformed quantities, empty input, duplicate order IDs, and floating-point rounding. Refactor parsing to emit good records and bad records as tagged outputs. Assert both outputs.

### Exit criteria

- Tests reproduce at least one bug before you fix it.
- No production cloud job is required to test basic transformation logic.

---

## Module 4 — GCP foundation and first Dataflow job (2 hours)

### Concepts

You need a billed project, enabled APIs, a regional Cloud Storage staging/temp location, and identities with suitable permissions. In production, use a user-managed worker service account with least privilege.

### Lab 4A: prepare a disposable learning environment

```powershell
$env:DF_PROJECT = "YOUR_PROJECT_ID"
$env:DF_REGION = "australia-southeast1"
$env:DF_BUCKET = "YOUR_GLOBALLY_UNIQUE_BUCKET"
gcloud config set project $env:DF_PROJECT
gcloud services enable dataflow.googleapis.com compute.googleapis.com logging.googleapis.com storage.googleapis.com bigquery.googleapis.com pubsub.googleapis.com artifactregistry.googleapis.com
gcloud storage buckets create "gs://$env:DF_BUCKET" --location=$env:DF_REGION --uniform-bucket-level-access
gcloud storage cp data\sales.csv "gs://$env:DF_BUCKET/input/sales.csv"
```

Before changing IAM, list the permissions needed by the **job submitter** and the **worker service account** separately. Do not use Owner as a shortcut.

### Lab 4B: run the batch pipeline

```powershell
python pipelines\sales_batch.py `
  --input "gs://$env:DF_BUCKET/input/sales.csv" `
  --output "gs://$env:DF_BUCKET/output/sales-summary" `
  --runner DataflowRunner `
  --project $env:DF_PROJECT `
  --region $env:DF_REGION `
  --temp_location "gs://$env:DF_BUCKET/temp" `
  --staging_location "gs://$env:DF_BUCKET/staging" `
  --job_name "sales-batch-$([DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss'))"
```

### Observe

In the Dataflow job page, locate the graph, stages, worker count, elapsed time, logs, and job ID. Compare the Beam transforms in code with fused stages in the execution graph. They need not map one-to-one.

### Deliberate failure

Use a nonexistent input path. Find the first useful error in job messages or Cloud Logging. Write a five-line incident note: symptom, scope, evidence, cause, repair.

### Cleanup

Delete learning outputs and the bucket when no longer needed. Verify no streaming jobs remain running.

---

## Module 5 — Production batch ETL (3 hours)

### Build

Create a Cloud Storage → validation → transformation → BigQuery pipeline with:

- An explicit BigQuery schema.
- Good and bad record outputs.
- Idempotent/re-runnable behavior.
- Beam metrics for read, valid, invalid, and written records.
- Unit and transform tests.

### Investigate

- File size and number: why are thousands of tiny files harmful?
- Shuffle: which transforms force data redistribution?
- Sink semantics: can retries duplicate external side effects?
- Batch optimization: what work can be combined before shuffle?

### Checkpoint

Given a rerun after partial success, explain how your output design avoids corrupting or duplicating data.

---

## Module 6 — Streaming fundamentals (2 hours)

### Learn the four questions

1. **What** is computed? Transforms such as sum or count.
2. **Where in event time** is it computed? Windows.
3. **When** is a result emitted? Triggers and watermarks.
4. **How** are repeated results related? Accumulation mode.

Definitions:

- **Event time:** when the event occurred at the source.
- **Processing time:** when the system processes it.
- **Watermark:** the system's estimate of event-time completeness.
- **Window:** a finite grouping of an unbounded stream.
- **Trigger:** determines when panes are emitted.
- **Allowed lateness:** how long late events may still affect a window.

### Paper lab

For a five-minute fixed window, process events arriving in this order:

| Event | Event time | Arrival time | Value |
|---|---|---|---:|
| A | 10:01 | 10:01 | 4 |
| B | 10:04 | 10:04 | 3 |
| C | 10:02 | 10:07 | 5 |
| D | 10:06 | 10:07 | 2 |

Draw window assignments and explain whether C is out of order, late, or dropped; the answer depends on the watermark and allowed-lateness policy, not wall-clock intuition alone.

### Checkpoint

Explain why “a five-minute window always produces output exactly every five wall-clock minutes” is false.

---

## Module 7 — Pub/Sub streaming lab (3 hours)

### Architecture

```text
event producer -> Pub/Sub topic -> Dataflow -> BigQuery
                                      |
                                      +-> dead-letter destination
```

### Build requirements

- Parse JSON events and assign event timestamps.
- Validate schema and route invalid messages separately.
- Key by store.
- Calculate order revenue in fixed five-minute event-time windows.
- Write window start/end with the result.
- Add counters and a distribution metric.

### Experiments

1. Send events in order.
2. Send an older event after newer ones.
3. Send duplicates.
4. Send malformed JSON.
5. Pause the producer and watch backlog/system lag.
6. Resume it and observe autoscaling/recovery.

For each experiment, predict first and record actual metrics. Distinguish source backlog, data freshness, system latency, and watermark lag.

### Semantics checkpoint

Dataflow's default streaming mode is exactly-once within its processing guarantees, while at-least-once mode may reduce latency/cost for duplicate-tolerant cases. Exactly-once processing does not make arbitrary external side effects magically transactional; reason about each source, transform, and sink.

---

## Module 8 — Stateful processing, timers, and joins (3 hours)

### Learn and build

- Stateful `DoFn` scoped by key and window.
- Event-time and processing-time timers.
- Streaming joins and why unbounded joins require windowing/state controls.
- Deduplication and its retention/memory trade-offs.

Build per-device anomaly detection that remembers recent values, sets a timer, and emits an alert when a threshold is exceeded. Test it with Beam's testing utilities.

### Expert question

Why can indefinitely retaining every seen event ID make a “correct” deduplication design operationally impossible?

---

## Module 9 — Operations and troubleshooting (3 hours)

### Observe the right signals

- Job state and job messages.
- Element counts and custom metrics.
- CPU, memory, worker count, and autoscaling decisions.
- Backlog, throughput, system latency, data freshness, and watermarks.
- Per-stage bottlenecks, hot keys, and sink throttling.

### Operations drills

1. Break IAM and identify the denied principal, permission, and resource.
2. Introduce a slow transform and locate the bottleneck.
3. Introduce a hot key and recognize skew.
4. Trigger malformed data and verify dead-letter behavior.
5. For streaming, compare **cancel** (stop now; in-flight data can be lost) with **drain** (stop new ingestion and finish buffered work; can take time and cost money).
6. Practice replacing/updating a streaming job and document rollback.

### Incident template

```text
Impact:
Start/detection time:
Current job and region:
Source backlog/watermark:
First failing stage:
Relevant job message/log evidence:
Most likely cause:
Mitigation:
Verification:
Prevention:
```

---

## Module 10 — Performance and cost engineering (3 hours)

### Learn

Performance is often constrained by shuffle, hot keys, inefficient serialization, expensive per-record setup, external service limits, or insufficient parallelism—not merely worker CPU. Dataflow can autoscale, but autoscaling cannot repair an inherently serial key or a throttled sink.

### Experiments

- Compare a pure `Map` pipeline with a keyed aggregation.
- Cache expensive clients in `DoFn.setup()` rather than recreate per record.
- Batch external writes where supported.
- Test worker types and min/max workers using a controlled dataset.
- Compare total cost, throughput, and correctness—not just runtime.
- Study Streaming Engine, Dataflow Shuffle, resource-based billing, and Dataflow Prime before selecting them.

### Checkpoint

Create a table with baseline, change, runtime/lag, worker usage, output correctness, and estimated cost. Never claim an optimization without measurements.

---

## Module 11 — Security and networking (2 hours)

### Production checklist

- Separate submitter and worker identities.
- Use a user-managed worker service account and least privilege.
- Restrict access to sources, sinks, staging, temp, logs, images, and secrets.
- Use regional placement intentionally.
- Understand private IP workers, subnet selection, firewall/NAT, Private Google Access, and VPC Service Controls where applicable.
- Decide whether Google-managed encryption is sufficient or CMEK is required.
- Avoid secrets in source code, pipeline options, and logs.

### Threat-model exercise

For Pub/Sub → Dataflow → BigQuery, list assets, principals, trust boundaries, possible data exfiltration paths, and audit evidence.

---

## Module 12 — Templates, CI/CD, and safe change (3 hours)

### Learn

- Direct submission is useful for development.
- Templates separate pipeline construction from job launch.
- Flex Templates package code and dependencies in a container image and support richer deployment needs.
- A mature pipeline has reproducible dependencies, tests, image/version identifiers, environment-specific configuration, validation, rollout, monitoring, and rollback.

### Build

Package the batch ETL as a Flex Template. Create dev and prod parameter sets. Your pipeline should fail early on invalid parameters and expose version metadata.

### Release gate

- Unit/transform tests pass.
- Small integration job passes.
- IAM and network prerequisites are validated.
- Dashboard and alerts exist.
- Rollback/replacement procedure is written.
- Cleanup and ownership are defined.

---

## Module 13 — Architecture judgment (expert)

For each case, choose Dataflow or an alternative and defend correctness, latency, scale, operations, skills, and cost:

1. Daily SQL-only transformations already inside BigQuery.
2. A 24/7 fraud feature stream with out-of-order events.
3. A legacy Spark workload requiring minimal change.
4. A tiny webhook that validates and forwards one record at a time.
5. A 30 TB backfill that must share transformation logic with a live stream.

Expertise means knowing when **not** to use Dataflow.

---

## Capstone — Reliable retail analytics platform

### Scenario

Build a production-style platform that ingests retail orders in real time and supports a historical backfill using shared transforms.

### Required architecture

- Streaming: Pub/Sub → parse/validate → event-time aggregation → BigQuery.
- Batch: Cloud Storage → the same validation/business transforms → BigQuery.
- Invalid records: durable dead-letter destination with error reason and original payload.
- Operations: metrics, dashboard/alerts, incident runbook, drain/cancel decision, and recovery test.
- Delivery: tests, pinned dependencies, Flex Template, versioned configuration, and rollback plan.
- Security: user-managed service account and documented minimum access.

### Acceptance tests

1. Valid records produce the expected result.
2. Malformed records never silently disappear.
3. Late and out-of-order events behave according to the documented policy.
4. A replay does not corrupt the target.
5. A worker retry does not create unsafe external side effects.
6. The operator can locate a bottleneck from metrics/logs.
7. The streaming job can be safely replaced or stopped.
8. All temporary resources can be identified and removed.

### Scoring rubric (100)

| Area | Points |
|---|---:|
| Beam model and code structure | 15 |
| Batch correctness and replay | 15 |
| Streaming time semantics | 20 |
| Testing and data quality | 15 |
| Observability and operations | 15 |
| Security and deployment | 10 |
| Performance/cost evidence | 10 |

Score 80+ and be able to defend every trade-off aloud before calling the course complete.

---

## Final oral exam

Answer without notes:

1. Beam versus Dataflow versus a Dataflow job?
2. Bounded versus unbounded data?
3. Why are windows necessary for many streaming aggregations?
4. Event time versus processing time?
5. What does a watermark claim—and not claim?
6. What causes shuffle, and why is it expensive?
7. How do hot keys appear operationally?
8. What can autoscaling solve and not solve?
9. Exactly-once versus at-least-once, including sink side effects?
10. Drain versus cancel?
11. How do you test without submitting every change to Dataflow?
12. How do worker identity and submitter identity differ?
13. Why use Flex Templates?
14. How do you make a backfill safe?
15. When should you choose a different GCP service?

## Current primary references

- [Dataflow overview](https://docs.cloud.google.com/dataflow/docs/overview)
- [Create a Python pipeline](https://docs.cloud.google.com/dataflow/docs/guides/create-pipeline-python)
- [Develop and test pipelines](https://docs.cloud.google.com/dataflow/docs/guides/develop-and-test-pipelines)
- [Deploy pipelines](https://docs.cloud.google.com/dataflow/docs/guides/deploying-a-pipeline)
- [Stop a pipeline](https://docs.cloud.google.com/dataflow/docs/guides/stopping-a-pipeline)
- [Exactly-once processing](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once)
- [Dataflow pricing](https://cloud.google.com/dataflow/pricing)
- [Apache Beam programming guide](https://beam.apache.org/documentation/programming-guide/)

