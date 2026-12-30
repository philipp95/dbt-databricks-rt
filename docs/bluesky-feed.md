# Reference feed: Bluesky Jetstream

The order pilot proves the rules with ten fixture messages. The reference feed puts real traffic
through the same design: every like, post, repost, follow and profile change on the Bluesky
network, as it happens.

## Why this feed

[Jetstream](https://bsky.network/docs/jetstream/) streams every record change on the AT Protocol
network as JSON over one WebSocket. It is public, needs no account and delivers 300 to 500 events
per second for the `app.bsky` collections. It fits the event contract of the
[proposal](architecture.md) without bending it:

| Contract requirement | Jetstream |
|---|---|
| Stable business key | The record's `at://` URI: author `did`, `collection` and `rkey` |
| Version that orders the changes of one key | `rev`, the revision of the author's repository. It is a 13-character sortable id that grows with every commit of that author |
| Full images | A create or update carries the whole record |
| Explicit deletes | `operation: delete`, without a record |
| Globally unique event id | The record URI plus `rev` |
| Duplicates | Delivery is at-least-once. Every reconnect repeats events |
| Bursts | A resume after an outage or a replay from a past time arrives many times faster than live traffic |

Two things in the feed are easy to get wrong, and both are the mistakes the proposal warns about:

- `seq` and `time` belong to one Jetstream host. The two public hosts number the same events
  differently and see them at different moments. Neither can order the changes of a record once a
  consumer fails over. Only `rev` can.
- `time` is when a host saw the event, not when the user acted. `record.createdAt` is the time
  the client claims. The pipeline keeps both and orders by neither.

## The bridge

`local/rtlocal/jetstream_bridge.py` plays the producer team. It subscribes to
`network.bsky.jetstream.subscribeEvents` with `kinds=commit` and the collections `app.bsky.feed.*`,
`app.bsky.graph.*` and `app.bsky.actor.*`, and publishes every frame unchanged to the topic
`bsky-commits`. The message key is the record URI, so all changes of one record share a partition.

After a disconnect the bridge reconnects to the same host at the last sequence number, which
repeats exactly one event. If that host keeps failing it switches to the other host and resumes
by time, five seconds earlier. Because the hosts saw events at different moments, such a switch
can repeat many more events than five seconds' worth.

```bash
local/rt bridge start                        # live
local/rt bridge start --resume               # continue after an outage: the backlog is a burst
local/rt bridge start --replay-seconds 600   # send the last ten minutes again
local/rt bridge stop
```

## Tables and views

| Object | Owner | Content |
|---|---|---|
| `ps_bsky_raw` | Lakeflow | Every Kafka message: broker coordinates, key and the original bytes |
| `ps_bsky_changes` | Lakeflow | One row per accepted delivery of a commit event. Repeats stay in |
| `ps_bsky_records_current` | Lakeflow | One row per record that still exists, by AUTO CDC on `rev` |
| `ps_bsky_records_by_cdc` | dbt | The maintained state as a view |
| `ps_bsky_records_by_query` | dbt | The same state ranked from the full history at query time |
| `ps_bsky_live_collections` | dbt | Records per collection that still exist |
| `ps_bsky_live_post_engagement` | dbt | Likes and reposts per post that still exist. An unlike retracts |

The expectation `valid_change` drops a row unless it has an author, a collection, a record key, a
13-character `rev`, a readable event time, a known operation and, for a create or update, a
content id. Post text stays in Bronze. The accepted changes keep its length only.

Three dbt tests guard the state: the record key is unique, no two different changes share a
`rev`, and the two state views agree on every business column.

## The scripted test

`local/rt run-test` drives the feed through the situations the proposal asks to test. The probe
publishes a marker every 15 seconds into the same topic and measures when the dbt view
`ps_bsky_records_by_cdc` first shows it.

| Phase | What happens | Default |
|---|---|---|
| Steady | Live traffic | 75 minutes |
| Producer outage | The bridge is stopped. Markers keep flowing | 5 minutes |
| Catch-up | The bridge resumes from its cursor. The backlog arrives as a burst | until the feed lag is under 5 seconds |
| Replay burst | The bridge sends the last 10 minutes again. Every event is a duplicate | until the feed lag is under 5 seconds |
| Pipeline restart | The pipeline is stopped for 60 seconds and resumed without a reset | 60 seconds |
| Drain and verify | Bridge and probe stop, the flows drain, `dbt build` runs every Bluesky model and test | a few minutes |

Between the disturbances the feed runs undisturbed for 8 minutes. Everything is stopped at the
end. The run folder under `.runtime/results/` holds the marker file, the timeline, the event log,
the bridge statistics, the machine health log, `summary.json` and `report.md`.

Every phase length is an option, see `local/rt run-test --help`. `--continue-run` keeps the data
of an earlier run and resumes the feed from its saved cursor, so a second run starts with a large
state and a catch-up burst. A service that stops on its own during the test is restarted and the
restart is written to the timeline.

Score the marker file with the scorer of the pilot:

```bash
python local/score.py .runtime/results/<run>/probe-bluesky.csv
```

## Limits of the reference model

- Account and identity events are not applied. When an account is deleted its records stay in
  the current state.
- The data is public, but it is personal data. The emulation keeps it on the local disk only.
  Run `local/rt clean` after a test.
- The public Jetstream hosts are a shared service. One connection for a test of a few hours is
  normal use. Do not build a product on them without reading their terms.
- To use this feed on Databricks the bridge has to publish to a broker the workspace can reach,
  with that broker's authentication. The bridge only knows the local broker today.
