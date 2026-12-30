# dbt-databricks-rt

Sub-minute analytics with dbt and Databricks. A continuous Lakeflow pipeline reads events from
Kafka or Azure Event Hubs and keeps the current state of every business key. Ordinary dbt views
carry the live business logic and are evaluated on every query. dbt deploys the views once and
never runs per batch.

The repository holds three things:

- the **order pilot** of the [architecture proposal](docs/architecture.md): a Databricks bundle,
  Lakeflow SQL, a dbt project and fixtures that pin down the hard cases,
- a **reference feed** with real traffic, the public [Bluesky Jetstream](docs/bluesky-feed.md),
- a **local emulation** that runs both on one machine, so the logic can be tested before a
  workspace is involved.

## Status

| Part | State |
|---|---|
| Order pilot: Lakeflow SQL, dbt views and tests, fixture protocol | Passes in the local emulation: 10 of 10 checks |
| Bluesky reference feed: bridge, Lakeflow SQL, dbt views and tests | Passes in the local emulation: 5.7 million events, no marker lost, undisturbed latency 13 to 18 s at the median and under 36 s at worst. See [results](docs/results/) |
| Databricks bundle, AUTO CDC, serverless continuous job, SQL warehouse | Not run yet. Follow the [sandbox trial](docs/databricks-sandbox.md) |

[What was checked, and how](docs/verification.md) lists every claim of the proposal with its
evidence.

## How it works

```mermaid
flowchart TD
    K["Kafka or Azure Event Hubs"] --> B["Bronze · raw bytes and broker coordinates"]
    B --> V["Parse and validate · expectation drops invalid rows"]
    V --> E["Accepted changes · append-only"]
    E --> C["AUTO CDC · one current row per key"]
    C --> D["dbt view · live business logic"]
    D --> S["SQL warehouse · app or dashboard"]
    E -. "comparison" .-> A["dbt view · rank the history at query time"]
```

Lakeflow owns the three tables. dbt owns the views and the tests. A change is visible to a
consumer as soon as the pipeline has committed it and the consumer queries again.

## Repository layout

| Path | Content |
|---|---|
| `databricks.yml` | Bundle with two pipelines and their continuous jobs, paused by default |
| `lakeflow/orders/` | Lakeflow SQL of the order pilot |
| `lakeflow/bluesky/` | Lakeflow SQL of the reference feed |
| `dbt/` | One dbt project for both feeds. Models and tests carry the tag `orders` or `bluesky` |
| `fixtures/` | Order messages for the fixture protocol and two SQL helpers |
| `local/check.py`, `local/make_marker.py`, `local/score.py` | Pilot scripts: SQLite check, marker generator, latency scorer |
| `local/rt`, `local/rtlocal/` | The local emulation and its command line |
| `tests/` | Unit tests of the emulation |
| `docs/` | Proposal, sandbox trial, local emulation, reference feed, verification, results |

## Try it on one machine

Linux, Java 17 or 21 and [uv](https://docs.astral.sh/uv/) are enough. Nothing needs root, Docker
or a cloud account.

```bash
uv sync                    # Python environment
local/rt setup             # Kafka and the Spark connector jars, checksum-verified
local/rt check-fixtures    # order fixture protocol end to end, about two minutes
local/rt run-test          # timed Bluesky test, about two hours, stops everything at the end
```

Everything listens on `127.0.0.1` only, and a watchdog stops all processes after three hours at
the latest. [Local emulation](docs/local-emulation.md) explains the stand-ins and their limits.

## Deploy to a Databricks sandbox

The [sandbox trial](docs/databricks-sandbox.md) walks through the bundle deployment, the fixture
protocol and the latency measurement on a workspace. It is the next step and the only way to
answer the question the proposal asks.

## Documentation

- [Architecture decision proposal](docs/architecture.md)
- [Databricks sandbox trial](docs/databricks-sandbox.md)
- [Local emulation](docs/local-emulation.md)
- [Reference feed: Bluesky Jetstream](docs/bluesky-feed.md)
- [What was checked, and how](docs/verification.md)
- [Results of local test runs](docs/results/)
