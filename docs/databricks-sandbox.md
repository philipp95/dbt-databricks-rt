# Databricks sandbox trial

**Sandbox pilot.** Determine whether Kafka or Azure Event Hubs can drive the correct order state in a consuming application in less than 60 seconds. Compare a dbt view that derives state at read time with a dbt view over continuously maintained state. Read [the design note](architecture.md) for the architecture, alternatives and rollout gates.

Run every command on this page from the repository root.

## What has been verified

Nothing on this page has run on a Databricks workspace yet. The Lakeflow SQL, the dbt project and the fixture protocol have run on one machine with open-source Spark, Delta Lake and Kafka. [Local emulation](local-emulation.md) lists what that run covers and what it cannot cover. The Databricks bundle, the broker credentials, serverless continuous execution, AUTO CDC itself, the dbt-databricks adapter and the latency on Databricks must still be validated in a sandbox. No production service, broker publisher, app UI or production monitoring is installed by this kit.

## Check the SQL logic without any service

Use Python 3.10+ with its standard library.

```bash
python local/check.py
```

This runs the order views and comparison tests against SQLite for all three fixture stages, deliberately removes a comparison row, and injects a conflicting order version. It needs no credentials. Keep assertions enabled.

## Run a Databricks sandbox trial

1. Use a dedicated test topic or Event Hub and a new empty Unity Catalog schema. The job, pipeline and dbt models share this test schema. Never point them at production. Use a workspace with serverless Lakeflow pipelines, a SQL warehouse, network access to the broker and an approved Unity Catalog service credential. The pipeline identity needs permission to use the credential and schema, read the topic, and create its datasets. The dbt identity needs warehouse access, read access and permission to create views in the schema. Use the same workspace for the CLI and dbt.
2. Install a current Databricks CLI and authenticate with a sandbox profile. In an isolated Python environment install a compatible dbt Core and dbt-databricks pair. The example uses interactive OAuth for a developer. Lock resolved versions once validated. Use workload identity for automation. Confirm the selected host, identity, region and features before deployment.
3. Set the following non-secret values in your shell. For Azure Event Hubs the topic is the event hub name, and the bootstrap address usually ends in .servicebus.windows.net:9093. For other Kafka services use the broker's configured endpoints and authentication. The supplied SQL assumes serviceCredential is supported for that broker and workspace. Otherwise configure the supported authentication in lakeflow/orders/broker.sql before deployment. Never paste passwords into the bundle.
   
```bash
export DATABRICKS_CONFIG_PROFILE='your-sandbox-profile'
export BUNDLE_VAR_catalog='your_test_catalog'
export BUNDLE_VAR_schema='your_unique_empty_schema'
export BUNDLE_VAR_bootstrap='your-namespace.servicebus.windows.net:9093'
export BUNDLE_VAR_topic='orders-pilot'
export BUNDLE_VAR_credential='your_uc_service_credential'
export PS_DBT_HOST='your-workspace-host-without-https'
export PS_DBT_HTTP_PATH='/sql/1.0/warehouses/your-warehouse-id'
databricks bundle validate -t dev
```

4. Review the resolved resources. Deploy only to your sandbox. The bundle holds two pipelines, each with its own continuous job: `orders_pipeline` is the pilot on this page, `bluesky_pipeline` is the [reference feed](bluesky-feed.md) and stays idle until you run it. Both continuous jobs are initially **paused**. Deployment creates resources. Running the pipeline and warehouse incurs cost. The command below first runs the pipeline once in triggered mode, creating the tables. For a first test, put the first fixture batch on the isolated topic before starting this update. Do not start a manual pipeline update concurrently with a continuous job.

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev orders_pipeline
```

5. Deploy the dbt views once after the pipeline succeeds. Use a clean checkout and keep any pre-existing profiles intact. The sample profile is a local example. Adjust the authentication method for the approved workspace setup.

```bash
cd dbt
cp -n profiles.example.yml profiles.yml
dbt debug --profiles-dir .
dbt build --select tag:orders --profiles-dir .
cd ..
```

6. In Jobs & Pipelines, resume the continuous job named `ps-orders-continuous-<catalog>-<schema>` and check that its pipeline is running continuously. The job controls the execution mode. Allow start-up to settle. A redeploy with the default bundle can pause the job again. Do not run dbt for each batch. Run the remaining fixture stages, then the latency test.
7. At the end, pause the continuous job, ensure the active pipeline has stopped and release any warehouse kept warm for this exercise. Review sandbox resources and retention with their owner before cleanup. The bundle does not expire automatically.

## Fixture protocol

Publish one JSON object per Kafka message, keyed by order_id, using an approved producer. Each JSONL line is a separate UTF-8 message. Use a fresh topic without unrelated events, no Kafka tombstones, one currency and full row images. The pilot treats DELETE as an explicit JSON event. The initial offset is the earliest retained record. Restarts use checkpoints. Wait for all records from one stage to propagate before continuing. For the SQL examples, select the same catalog and schema as the bundle.

| File in fixtures/ | Expected surviving order IDs | Paid total, cents | What it checks |
|---|---|---:|---|
| 01_initial.jsonl | 101, 102 | 9,000 | Two different starting states |
| 02_changes.jsonl | 101, 103 | 6,000 | Update, delete and new paid order |
| 03_replay.jsonl | 101, 103, 104 | 6,000 | Late update, stale pre-delete event, duplicate and fresh marker |
| invalid.jsonl | 101, 103, 104 | 6,000 | Missing version remains in Bronze and fails the expectation |

After stage 3, 101 must still be paid at version 30. Order 102 must remain absent. After invalid.jsonl, confirm ten raw messages and nine accepted changes if each line was sent exactly once with no other traffic. Inspect the expectation metric and original payload. A malformed message is preserved in the raw table. This pilot does not run an automated repair process. A production quarantine workflow needs a named owner.

Use fixtures/read_result.sql and the following query after each stage. The dbt equality test reads two independently advancing relations, so pause input and wait for the pipeline to drain before comparing. To test restart, pause the job after stage 2, send stage 3, then resume it without a reset.

```sql
SELECT count(*) AS current_orders, sum(paid_cents) AS paid_cents
FROM ps_live_orders;
```

```bash
(cd dbt && dbt test --select tag:orders --profiles-dir .)
```

The version-conflict test detects inconsistent data after ingestion. It cannot prevent an ambiguous write. For production, enforce one distinct change per key and version upstream, handle invalid messages explicitly and add an independent raw-to-accepted count check. Keep the ranking view and full-history comparisons for bounded validation runs. Avoid a full scan on every live request.

## Measure the real consumer

Use fresh marker IDs on the isolated topic **after** the correctness test. Each marker is an open, zero-value order. Generate a message immediately before publication and pipe the JSON to the test producer, retaining a copy of the exact payload. For sustained tests generate messages inside a long-lived producer. The helper only prints JSON.

```bash
python local/make_marker.py 1000001
```

Log the emitted order_id and produced_at_ms. Observe the first response displaying that exact order and version at the consumer. Record epoch milliseconds on synchronized clocks or measure both times in one harness. If the screen normally filters open orders, use a test page or a matching marker that is supposed to be visible. Use fixtures/trace_marker.sql to isolate delays. A SQL response alone measures only query visibility. For the baseline, substitute ps_orders_by_query for ps_live_orders and measure separately. For a real comparison, test each path under the same generated workload and concurrency.

Export the **full producer list** left joined to first observations into a CSV with the header below. Allow every marker at least 60 seconds to arrive before closing the measurement, then leave visibility blank for any missing record. Keep an individual row for every marker. Example values below are illustrative.

```csv
marker_id,produced_ms,visible_ms
1000001,1700000000000,1700000012000
1000002,1700000015000,
```

```bash
python local/score.py observations.csv
```

The scorer reports nearest-rank percentiles. Missing observations count as infinite delay. Exit code 1 flags any missing marker or delay of 60 seconds or more. Run separate files for steady traffic, bursts and restart scenarios. Score every test and report the worst delay. Numeric results from a few fixture messages cannot establish a production guarantee.
