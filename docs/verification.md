# What was checked, and how

The [proposal](architecture.md) says that no live measurements had been taken. This page records
what has been checked since, so that nobody has to take a claim on trust. Three kinds of evidence
exist. Only the third kind is still missing.

1. **Documentation.** The claim was read in the vendor documentation on 30 December 2026.
2. **Local run.** The claim was exercised by the [local emulation](local-emulation.md).
3. **Databricks run.** The claim was exercised on a workspace. Nothing has reached this level yet.

## Claims of the proposal

| Claim | Evidence | Source |
|---|---|---|
| A continuous job with one pipeline task runs the pipeline continuously, whatever the pipeline's own mode says. Databricks recommends this over the pipeline's continuous setting and advises to leave the pipeline mode on triggered | Documentation | [Pipeline task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/pipeline) |
| A streaming flow in a continuous pipeline starts a micro-batch every four seconds by default | Documentation | [Pipeline properties](https://docs.databricks.com/aws/en/ldp/properties) |
| Standalone streaming tables and materialized views always run triggered. `TRIGGER ON UPDATE` has a minimum interval of one minute | Documentation | [Pipeline task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/pipeline), [Schedule refreshes](https://docs.databricks.com/aws/en/sql/mv-st/schedule-refreshes) |
| Real-time update flows cannot write to Delta tables | Documentation | [Streaming on serverless compute](https://docs.databricks.com/aws/en/compute/serverless/streaming) |
| `CREATE FLOW ... AS AUTO CDC INTO` with `KEYS`, `APPLY AS DELETE WHEN`, `SEQUENCE BY`, `COLUMNS`, `STORED AS SCD TYPE 1` is the current syntax. The sequence must be sortable and never NULL. A `STRUCT` orders by several columns | Documentation | [AUTO CDC INTO](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into), [The AUTO CDC APIs](https://docs.databricks.com/aws/en/ldp/cdc) |
| `read_kafka` accepts `serviceCredential`. For Azure Event Hubs a Unity Catalog service credential is the recommended authentication on serverless compute | Documentation | [Kafka](https://docs.databricks.com/aws/en/connect/streaming/kafka/), [Authentication](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/authentication) |
| The smallest dbt microbatch slice is an hour | Documentation | [batch_size](https://docs.getdbt.com/reference/resource-configs/batch-size) |
| Lakebase continuous sync has a minimum interval of 15 seconds and needs a change data feed | Documentation | [Synced tables](https://docs.databricks.com/aws/en/oltp/projects/sync-tables/) |
| A dbt view deployed once shows new data on every query without another dbt run | Local run | `local/rt check-fixtures`, the timed Bluesky run |
| The order fixtures produce the documented states, including the late update, the stale event after a delete, the duplicate and the invalid message | Local run | `local/rt check-fixtures`, ten checks |
| Ranking at read time and maintained state agree | Local run | dbt tests `orders_agree` and `bsky_records_agree` |
| A paused and resumed pipeline neither loses nor resurrects a row | Local run, for the stand-in | `local/rt check-fixtures`, timed run |
| A change is visible in the consuming app in under 60 seconds | Local run, for one machine | [Results](results/) |
| The same holds on Databricks, with AUTO CDC, serverless compute and a SQL warehouse | Not yet | [Sandbox trial](databricks-sandbox.md) |

## Offline checks of the Databricks artefacts

Two checks need no workspace and run with the unit tests.

- `databricks.yml` is validated against the bundle schema that Databricks CLI 1.34.0 prints with
  `databricks bundle schema`. A misspelled or misplaced key fails the test
  (`tests/test_bundle_schema.py`, skipped when the CLI is not installed).
- The dbt project is parsed with the dbt-databricks adapter. All seven views, four sources and
  thirteen tests resolve to the catalog and schema of the bundle (`tests/test_dbt_project.py`).

Neither check executes SQL on Databricks. The Lakeflow SQL itself is only exercised locally.

## Findings that are not in the proposal

- **Databricks Free Edition cannot host this pilot.** Its outbound network access is limited to
  trusted domains, which rules out an external broker, and it excludes commercial use.
  [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- **Azure Event Hubs needs the standard tier or higher for the Kafka endpoint**, and accepts
  compressed batches on premium and dedicated only. The bridge and the fixture publisher send
  uncompressed.
  [Event Hubs for Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview)
- **Open-source Spark cannot run AUTO CDC on Delta Lake or Iceberg yet.** Details are in
  [Local emulation](local-emulation.md#why-not-spark-declarative-pipelines). The emulation
  therefore tests the rules of the flow, not the AUTO CDC engine.
- **A source timestamp is tied to the host that produced it.** The two public Jetstream hosts
  stamp the same event with different sequence numbers and times. After a failover only the
  author's revision orders the changes. See [the reference feed](bluesky-feed.md).
- **Maintained state costs more as it grows.** In the local run the merge time rose with the
  number of rows in the state table, because every micro-batch has to look for existing keys.
  The proposal already asks to benchmark this on Databricks.

## Still open on Databricks

Everything in the [sandbox trial](databricks-sandbox.md): bundle deployment, the service
credential, serverless continuous execution, AUTO CDC with its tombstone retention, expectation
metrics in the event log, the dbt-databricks adapter, latency under real load and cost.
