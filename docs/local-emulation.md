# Local emulation

The local emulation runs the pilot on one Linux machine with open-source parts only. It needs no
Databricks workspace, no cloud account and no Docker. Its job is to exercise the Lakeflow SQL, the
dbt project and the latency harness before a workspace is involved.

It is not a substitute for the [Databricks sandbox trial](databricks-sandbox.md). The last section
lists what it cannot prove.

## What runs where

```mermaid
flowchart TD
    J["Bluesky Jetstream · public WebSocket"] --> BR["Bridge · rtlocal.jetstream_bridge"]
    F["Order fixtures and markers"] --> K
    BR --> K["Apache Kafka 4.4 · single node, KRaft"]
    K --> P["Pipeline stand-in · Spark 4.3 Structured Streaming on Delta Lake 4.5"]
    P --> T["Delta tables on local disk"]
    T --> S["SQL endpoint · Spark Thrift Server"]
    D["dbt-spark · the same dbt project"] --> S
    S --> PR["Probe · the consuming app"]
    PR -. "markers" .-> K
```

| Databricks | Local stand-in | Same artefact on both sides |
|---|---|---|
| Kafka or Azure Event Hubs | Apache Kafka, one node, no authentication | Topic names, message keys and payloads |
| Lakeflow pipeline run by a continuous job | One long-running PySpark process, one micro-batch query per flow, four-second trigger | `databricks.yml` and every file under `lakeflow/` |
| `read_kafka` | Spark's Kafka source with the same options | The SELECT list of the Bronze table |
| Expectation with `ON VIOLATION DROP ROW` | Observed pass and fail counters plus a filter | The predicate text |
| `AUTO CDC ... SCD TYPE 1` | Sequence-gated `MERGE` that keeps tombstones | Keys, sequence, delete rule and column list |
| Pipeline event log | `.runtime/logs/event_log.jsonl`, one line per micro-batch | None |
| Unity Catalog schema | Hive metastore inside the SQL endpoint | Table and view names |
| SQL warehouse | Spark Thrift Server on `127.0.0.1:10000` | SQL dialect family |
| dbt-databricks | dbt-spark over Thrift | The whole `dbt/` project |

The pipeline stand-in reads `databricks.yml`, resolves the bundle variables and runs the SQL files
each pipeline lists. Nothing is copied or rewritten by hand. A statement outside the small subset
below stops the run with a clear error.

```sql
CREATE [OR REFRESH] STREAMING TABLE name [(CONSTRAINT c EXPECT (predicate) [ON VIOLATION DROP ROW], ...)] AS query;
CREATE [OR REFRESH] STREAMING TABLE name;
CREATE FLOW flow AS AUTO CDC INTO target FROM STREAM(source) KEYS (...)
    [APPLY AS DELETE WHEN condition] SEQUENCE BY expression
    [COLUMNS (...) | COLUMNS * EXCEPT (...)] [STORED AS SCD TYPE 1];
```

## Quick start

Requirements: Linux, Java 17 or 21, [uv](https://docs.astral.sh/uv/), about 1 GB of disk for the
downloads and a few GB for a long run.

```bash
uv sync                    # Python 3.12 environment with Spark, dbt and the Kafka client
local/rt setup             # downloads Kafka 4.4.0 and eleven connector jars, checks every checksum
local/rt check-fixtures    # the order fixture protocol end to end, about two minutes
```

`check-fixtures` starts Kafka, the SQL endpoint and the order pipeline, publishes the fixture
files, pauses and resumes the pipeline, sends the invalid message, runs `dbt build` and stops
everything. It prints one PASS or FAIL line per check.

To work with the stack by hand:

```bash
local/rt up                        # Kafka, SQL endpoint, both pipelines, dbt views
local/rt status
local/rt publish fixtures/01_initial.jsonl
local/rt sql "SELECT * FROM ps_live_orders ORDER BY order_id"
local/rt bridge start              # live Bluesky events into the bsky-commits topic
local/rt probe start --contract bluesky
local/rt dbt build --select tag:bluesky
local/rt down
local/rt clean                     # delete local data and logs, keep the downloads
```

`local/rt run-test` runs the scripted Bluesky test described in [the reference feed](bluesky-feed.md)
and writes a report to `.runtime/results/`.

## Safeguards

- Every process listens on `127.0.0.1` only: Kafka on 9092 and 9093, the SQL endpoint on 10000.
  The Spark web UI is off.
- `up` always starts a watchdog. It stops everything after three hours at the latest, or earlier
  with `--max-hours`. It also stops everything when the CPU stays at 95 °C or more for a minute.
  The reason is written to `.runtime/state/last_stop_reason.txt`.
- The pipeline uses three cores and 3 GB, the SQL endpoint two cores and 3 GB, Kafka 768 MB.
  Change the pipeline share with `PS_LOCAL_PIPELINE_CORES` and `PS_LOCAL_PIPELINE_MEMORY`.
- Everything the emulation writes lives under `.runtime/`, which git ignores.

## How the stand-ins behave

**Trigger interval.** Every flow starts a micro-batch every four seconds, the documented Lakeflow
default for streaming queries. Three chained flows therefore add up to roughly three intervals
plus the batch durations. Set `PS_LOCAL_TRIGGER_INTERVAL="2 seconds"` to try another value.

**Expectations.** The predicate runs on every row. A row for which it is false or NULL counts as
failed and is dropped. The counters land in the event log as
`<table>.<expectation>.passed_records` and `.failed_records`.

**AUTO CDC.** Each micro-batch is reduced to the newest change per key by the sequence
expression. A `MERGE` then applies it to a Delta table that also holds deleted keys as tombstones.
A change wins only when its sequence value is strictly greater than the stored one, so a replay or
a late event changes nothing and a deleted key cannot come back through a stale event. The
published table name is a view that hides the tombstones. Tombstones are never cleaned up locally.
On Databricks AUTO CDC keeps them for a limited time, which the proposal asks to test.

**Restart.** Stopping the pipeline process is the local form of pausing the continuous job.
Starting it again resumes from the checkpoints without a reset. During `run-test` a supervisor
restarts a pipeline, bridge, probe or SQL endpoint that stopped on its own, as a continuous job
restarts a failed run, and writes every restart to the timeline.

## Two ways to measure latency

**The probe** plays the consuming app. It publishes a marker and queries the dbt view once per
second until the marker shows. Its number includes the consumer's query and is the one the
60-second target is about. It has a resolution of about one second.

**The event log** gives a second, independent number. `rtlocal/reconstruct.py` follows each marker
through the micro-batches of the three flows and computes when the current-state table committed
it. It needs no query, so it still works when the consumer side is down. It leaves out the
consumer's query. The report shows both and how far they are apart.

The second view is not a luxury. In the first long run the SQL endpoint ran out of memory after
25 minutes because the probe never closed its cursors. The pipeline kept running for another
84 minutes and the event log still told the latency of every marker.

## Why not Spark Declarative Pipelines

Apache Spark 4.3 ships Declarative Pipelines with the same `CREATE FLOW ... AS AUTO CDC` syntax,
so it was the first candidate. It was tried on 30 December 2026 and cannot run this pilot yet:

- Its AUTO CDC needs a table format with DataSource V2 row-level operations. Delta Lake 4.5.0
  offers that only in its new connector (`spark.databricks.delta.v2.enableMode=STRICT`), and the
  merge then fails with "Delta copy-on-write write support is introduced in a follow-up change".
- Apache Iceberg has no released runtime for Spark 4.2 or 4.3. The latest is for Spark 4.1,
  which has no AUTO CDC.
- Open-source pipelines have no continuous mode, no expectations and no `read_kafka`.

Revisit this when Delta Lake or Iceberg supports row-level operations on a Spark version that has
AUTO CDC. Until then the stand-in above is the smallest thing that runs the same SQL files.

## What the emulation proves and what it cannot

| Question | Local emulation | Databricks sandbox |
|---|---|---|
| Do the Lakeflow SQL files parse the messages and columns as intended? | Yes, the same files run | Confirm once |
| Do the dbt views and tests compile and pass? | Yes, the same project | Confirm with dbt-databricks |
| Does state survive duplicates, late events, deletes and a restart? | Yes, for the stand-in MERGE | AUTO CDC itself must be tested |
| Does the fixture protocol hold? | Yes, `local/rt check-fixtures` | Repeat on the sandbox topic |
| Is a change visible in under 60 seconds? | For this machine and engine only | The only number that counts |
| Bundle deployment, service credential, serverless, continuous job | Not covered | Must be tested |
| Cost | Not covered | Must be measured |

Latency numbers from the emulation show how the mechanism behaves: chained micro-batches, a view
evaluated on read and a state table that grows. They say nothing about Databricks performance.
