# Plainsight | Sub-minute analytics with dbt and Databricks

**Architecture decision proposal · 30 December 2026**  
**Target**  A Kafka or Azure Event Hubs change should be visible in the consuming app in under 60 seconds. Several seconds of delay are acceptable.  
**Decision**  Use a continuous Lakeflow pipeline for event processing and ordinary dbt views for live business logic. Keep complex historical processing on its own schedule. Start with one topic and one consumer.

## 1. What is feasible

The warehouse can present continuously changing results through a dbt model. Deploy a SQL view once and each fresh query evaluates its definition against committed data. A running Databricks pipeline advances those inputs. The app must actually re-query. A cached dashboard can still miss the objective even when the data is ready. [1–4]

This proposal assumes an analytical read workload, Unity Catalog, serverless pipeline availability, an accessible broker and a SQL warehouse. The event format, peak message rate, retention, query concurrency and front end are unknown. All timing values below are proposed engineering targets. No live measurements have been taken.

| Option | How fresh data becomes visible | Decision for this case |
|---|---|---|
| Frequent dbt incremental runs | A scheduler starts a dbt invocation and the model commits | Good for historical processing. Scheduling, startup, concurrent writes and model dependencies consume the time budget. |
| dbt-managed standalone `streaming_table` or `materialized_view` | A Databricks refresh processes available data, then stops | Good for less urgent models. Standalone objects always run triggered. The minimum interval for `TRIGGER ON UPDATE` is one minute, before refresh time. [1,2,4] |
| Continuous ingestion plus a dbt view | Each query reads the latest committed data | Start here for immutable events, small windows and inexpensive transformations. Ranking a growing event history per request may become costly. |
| Continuous ingestion plus maintained state and a thin dbt view | Pipeline updates the state once, many consumers read it | Recommended for mutable orders, inventory and reusable operational datasets. Benchmark the extra writes against query savings. |
| Structured Streaming with custom code | A long-running Spark job manages streams and writes | Fallback when native flows cannot express a requirement. Budget for checkpoints, retries, deduplication, state migration and monitoring. [5] |
| Databricks real-time mode | A real-time flow writes to a supported operational sink | Reconsider for a future sub-second action. Real-time update flows cannot write directly to Delta tables. [5] |

**Two different concepts share the name microbatch.** The dbt strategy partitions a finite model run by event time. The smallest built-in time slice is an hour. That is a window size, not a restriction on run frequency. Spark micro-batches in a continuous pipeline advance from checkpoints as events arrive. [1,6]

## 2. Reference design

```mermaid
flowchart TD
    K["Kafka or Azure Event Hubs"] --> B["Bronze · retained raw bytes and broker coordinates"]
    B --> V["Validate and parse events"]
    V --> E["Accepted order changes"]
    V -. "violations" .-> Q["Alert and inspect raw records"]
    E --> C["AUTO CDC · one current row per order"]
    C --> D["dbt view · live order metrics"]
    D --> S["SQL warehouse · app or live dashboard"]
    E -. "pilot comparison" .-> A["dbt view · rank the history at query time"]
    E --> H["Scheduled dbt history and reconciliation"]
    P["Python dlt · batch reference data"] --> H
```

### Ownership and runtime

| Asset | Owner | How it advances |
|---|---|---|
| Topic, schema and ordering fields | Producer team | Each business change |
| `ps_broker_raw` | Lakeflow | Continuous read of broker payload and coordinates |
| `ps_order_changes` | Lakeflow | Parse and validate, retain every accepted delivery |
| `ps_orders_current` | Lakeflow | Apply changes by order key and source version |
| `ps_orders_by_cdc` and `ps_live_orders` | dbt | Deploy views when SQL changes, evaluate on read |
| `ps_orders_by_query` | dbt | Independent validation of last valid state from accepted events |
| Certified facts, dimensions and audits | dbt | Run on a separate schedule with a recorded cutoff |
| Observation, caching and display | Application team | Refresh within the agreed budget |

Databricks manages the pipeline graph and checkpoints. Use a continuous Lakeflow Job with one pipeline task. Keep the underlying pipeline in its default triggered mode so isolated test runs can finish. A continuous job controls the execution mode for that pipeline. Run dbt deployment and tests independently. A dependent task waiting for an always-running task to finish cannot provide timely updates. [1,7]

Use one owner for each table. Represent pipeline outputs as dbt sources and grant the dbt identity read access. Avoid creating a second dbt-managed object at a pipeline-owned name. Split ingestion and transformation pipelines in production when independent recovery or reuse justifies it. The pilot groups them to reduce setup. Measure each stage separately to identify slow commits. [8,9]

### Why Python dlt stays separate

The Python `dlt` package remains useful for periodic API and reference data loads. Its Databricks destination supports standard staged loading and a Zerobus append option. For an existing broker, read the topic directly in Lakeflow. Adding a separate consumer, cursor and load boundary complicates restart and latency measurement. Never assume that a dimension polled every hour satisfies a sub-minute freshness target. Show its own as-of timestamp or stream its changes too. [10–12]

## 3. Event contract and business correctness

The example uses a change stream of full order images. Choose the correct grain before picking the processing mode.

| Business question | Model | Handling corrections |
|---|---|---|
| Which actions occurred? | Append immutable events, one logical event per event ID | Deduplicate producer retries before reporting counts. Preserve deliveries separately. |
| What is the current state of each order? | AUTO CDC type 1, keyed by order ID | Latest valid version wins. An explicit delete removes current state. |
| Which customer segment applied at order time? | Versioned dimension with effective times and an as-of join | Define whether late corrections restate history. Source offsets alone cannot represent business time. |
| What is the total currently paid? | Sum paid amounts over current orders | State changes and deletes must retract prior contributions. |
| What cash moved? | Immutable payment and refund facts | Sum signed payment movements with a stable movement ID. Current orders cannot reconstruct cash flow. |

For example, order 101 is open for €40 at version 10 and paid for €42 at version 30. A cancellation at version 20 arrives last. The order remains paid at €42. If a newer delete arrives, the order disappears. Ranking only non-delete messages would incorrectly bring it back. The pilot tests both this ordering rule and a stale replay after a delete on a second key.

**Required producer guarantees**

- Key by a stable business ID. Use a globally unique event ID for replay and traceability. Multi-tenant flows need the tenant in the key.
- Provide a non-null version that orders changes for each key. If a transaction contains multiple changes for the same key, add an unambiguous row sequence. A Kafka offset orders one partition. A source timestamp alone can tie. Reject conflicting payloads for a single key and sequence before applying them. [13]
- Agree on full images, patch semantics, explicit nulls, deletes, currency and schema versions. The pilot handles JSON full images and explicit DELETE messages only. Add specific decoding for tombstone, Avro, Protobuf or Debezium formats.
- Record business event time, production time and broker coordinates separately. A backdated transaction may have seconds of processing delay and days of business lateness. Do not mix the two measurements.

**Quality and history**

The pilot preserves raw payloads before dropping invalid changes from the typed flow. Monitor expectation failures and reconcile rejected broker coordinates. For production, create a restricted quarantine workflow with reason, schema version, owner, alert and controlled correction path. Never expose raw payloads in general-purpose logs. A conflicting-version dbt test is a diagnostic after ingestion. It cannot retroactively protect a live consumer.

A stream-to-static lookup uses the dimension available when the event is processed. A later update does not fix a previously written row. Use a query-time join for current labels. Use an effective-time join and a correction process for historical values. Avoid an inner join that silently loses early facts. Bound stream-to-stream joins and time-window deduplication with explicit event-time rules. Define how to reconcile events that arrive after the watermark. [8,9,14]

## 4. Latency and serving

Measure the time from the producer publishing a unique change to the first response in which the consumer can observe it. Use a unique marker key per trial so that a newer change cannot overtake the observation. Instrument the actual path, including any API cache, dashboard refresh and rendering.

| Stage | Initial allocation | Observe |
|---|---:|---|
| Producer to queryable raw Delta | 8 s | Publish time, offsets and first raw read |
| Parse and validate | 7 s | First typed read, rejected rows |
| Apply state changes | 10 s | First read of the correct key and version |
| Consumer refresh or cache wait | 10 s | Request start and cache age |
| Query, network and display | 5 s | Warehouse queue and first visible response |
| **Design budget** | **40 s** | **20 s left before the 60 s boundary** |

These allocations guide investigation. Adding individual stage percentiles does not produce an end-to-end percentile. The cited pipeline documentation lists a four-second default for streaming queries. It controls when work can begin. Each commit, queue and dependency adds time. Begin with defaults and measure before reducing intervals. Smaller batches may raise cost and create more files. [1,15]

**Proposed pilot gate**  Aim for p95 at or below 30 seconds, p99 below 60 seconds and zero lost or unexplained events. Flag every observation of 60 seconds or more. If every single event has a strict deadline, any breach fails that requirement regardless of percentiles. Test restarts separately and agree how the app shows stale data during an outage.

For an analytical screen start with direct SQL queries, an available warehouse and a bounded refresh interval. If every browser polls independently every five seconds, 100 active browsers produce approximately 20 queries per second even before multiple widgets. Test the actual concurrency. Coalesce identical requests where access policies allow it. Display last successful source progress and signal staleness when it stalls. Monitor a heartbeat on quiet topics.

For many concurrent point lookups benchmark a serving database only if direct SQL fails the response-time target. Lakebase continuous sync introduces a separate freshness boundary, with a documented minimum interval of 15 seconds and change feed requirements. Re-budget and re-test the whole path. For event-triggered commands or alerts, a direct broker consumer can issue the action independently of analytical refresh. [16]

## 5. Production safeguards

| Failure mode | Required response |
|---|---|
| Lost connection or growing lag | Track per-partition lag, event age, throughput and backpressure. Estimate catch-up seconds as `backlog / (processed_per_second - incoming_per_second)`. If the denominator is zero or negative, the stream cannot catch up. |
| Broker expiry | Keep broker retention above expected outage plus catch-up and safety margin. Alert before expiry. Data that expired before reaching Bronze requires an independent archive or producer replay. |
| Code change affecting history | Version the target, replay from retained Bronze, compare at a fixed cutoff, then repoint the serving view. Keep the old target for rollback. Never issue an unreviewed full refresh against a short-retention topic. [4,8] |
| Duplicated or late data | Track event IDs, authoritative versions and deletion handling. Test how long late data can arrive, including after state cleanup. Reconcile against a trusted source. |
| Mutable upstream Delta table | Use Delta change data feed when propagating updates and deletes to a downstream stream. Archive changes that must outlive source retention. Skipping change commits omits corrections. [17] |
| Heavy joins or aggregations | Examine query plans and latency first. If precomputation is justified, use a pipeline-owned materialized view and check incremental eligibility with `EXPLAIN CREATE MATERIALIZED VIEW`. Watch event logs for full recomputes. [18] |
| Pipeline appears healthy but data is stale | Join pipeline event logs, broker progress and observed canary delay. Alert on missing markers independently of dbt run status. Include the deployment SHA, pipeline ID and dbt invocation ID where applicable. [9,11] |

Compare the daily cost of continuous ingestion alone plus read-time ranking against continuous ingestion with maintained state plus lighter queries. Measure idle and peak compute, SQL warehouse hours, broker traffic, storage and maintenance, cost per million accepted messages and cost per thousand reads. Run separate trials with the unnecessary flow disabled for an honest cost comparison. The side-by-side pilot validates correctness and response times, but its shared compute cannot isolate each design's cost.

## 6. Delivery plan for Plainsight

1. **Verify the event contract.** Select one real topic, decoder, key, ordering rule and consumer. Agree on the end-user freshness measurement and expected peak load. Verify credentials and network reachability.
2. **Prove correctness.** Run the supplied fixtures in an isolated schema and topic. Reconcile at fixed cutoffs. Inject duplicates, deletes, out-of-order events and malformed messages. Confirm that retrying after a pause neither loses nor resurrects an order.
3. **Prove latency and cost.** Run a representative day of steady traffic, realistic bursts and skewed keys, plus cold starts, failover and restart tests. Emit a distinct probe every 15 seconds, yielding 5,760 probes over 24 hours. Collect p50, p95, p99, maximum, misses, catch-up time and cost. Test a cached or disconnected client too.
4. **Promote only after a recovery drill.** Verify a versioned rebuild from Bronze, view cutover and rollback. Shadow the existing trusted result for a business cycle. Use platform permissions to separate raw, curated and serving layers.
5. **Package the reusable parts.** Keep `dbt-plainsight` focused on key and grain tests, event metadata conventions, as-of joins, reconciliation and logging. Put Lakeflow SQL, job resources, deployment and runbooks in a companion Databricks project. Keep Python dlt connectors independent. Add a second topic before generalizing.

### If the team wants to author everything in dbt

Start with native dbt views and explicit Lakeflow SQL. If duplicated definitions become costly, prototype a build step that reads `dbt compile` output and `manifest.json`, selects only tagged models and wraps their SQL in pipeline declarations. This would be custom Plainsight tooling. It must preserve environment-specific names and dependencies, prevent dbt from materializing those same objects and validate generated SQL with a real test pipeline. [19]

Allow only explicit projections, filters and approved key-based patterns initially. Require metadata for stream inputs, state keys, event time and update policies. Reject ambiguous joins, full-history ranking, arbitrary incremental macros and warehouse side effects. A general SQL model cannot tell a generator what constitutes a late event, whether a correction must rewrite history or how long to hold state. Keep generated SQL reviewable and compare with the hand-written version before adopting it.

## Primary references

1. [Databricks — triggered and continuous execution](https://docs.databricks.com/aws/en/ldp/concepts/pipeline-mode)
2. [Databricks — refresh schedules and trigger limits](https://docs.databricks.com/aws/en/sql/mv-st/schedule-refreshes)
3. [dbt — view materialization](https://docs.getdbt.com/docs/build/materializations)
4. [dbt — Databricks streaming tables and materialized views](https://docs.getdbt.com/reference/resource-configs/databricks-materialized-views)
5. [Databricks — streaming on serverless compute](https://docs.databricks.com/aws/en/compute/serverless/streaming)
6. [dbt — microbatch time slices](https://docs.getdbt.com/reference/resource-configs/batch-size)
7. [Databricks — continuous pipeline job and bundle configuration](https://docs.databricks.com/aws/en/jobs/tasks/pipeline)
8. [Databricks — streaming table semantics](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables)
9. [Databricks — Lakeflow engineering practices](https://docs.databricks.com/aws/en/ldp/best-practices)
10. [dltHub — Python dlt Databricks destination](https://dlthub.com/docs/dlt-ecosystem/destinations/databricks)
11. [Databricks — Kafka ingestion, schema and lag](https://docs.databricks.com/aws/en/connect/streaming/kafka/)
12. [Microsoft — Azure Event Hubs authentication](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/authentication)
13. [Databricks — CDC sequence requirements](https://docs.databricks.com/aws/en/data-engineering/what-is-cdc) and [pipeline SQL syntax](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into)
14. [Databricks — selecting flow patterns and join semantics](https://docs.databricks.com/aws/en/ldp/best-practices/choose-pattern)
15. [Microsoft — Azure Databricks pipeline properties](https://learn.microsoft.com/en-us/azure/databricks/ldp/properties)
16. [Databricks — Lakebase synced tables](https://docs.databricks.com/aws/en/oltp/projects/sync-tables/)
17. [Databricks — Delta streaming](https://docs.databricks.com/aws/en/structured-streaming/delta-lake) and [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed)
18. [Databricks — incremental refresh for materialized views](https://docs.databricks.com/aws/en/ldp/incremental-refresh/)
19. [dbt — compile](https://docs.getdbt.com/reference/commands/compile) and [manifest](https://docs.getdbt.com/reference/artifacts/manifest-json)

