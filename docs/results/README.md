# Results of local test runs

These numbers come from the [local emulation](../local-emulation.md) on one machine. They show
how the design behaves: chained micro-batches, a dbt view evaluated on read and a state table that
grows. They are not Databricks numbers. AUTO CDC is replaced by a stand-in, and the engine, the
hardware and the load differ. The [sandbox trial](../databricks-sandbox.md) is still open.

## 30 December 2026

Machine: a mini PC with an Intel Core i5-1235U (12 threads) and 32 GB of memory. The pipeline
stand-in had three cores, the SQL endpoint two. Feed: the public
[Bluesky Jetstream](../bluesky-feed.md), about 440 events per second, with bursts up to 16,900.
All runs took place between 19:04 and 21:52 UTC.

### Latency

Time from publishing a marker until the dbt view `ps_bsky_records_by_cdc` shows it. "Undisturbed"
leaves out every marker that an outage, a burst or a restart touched.

| Run | Length | State rows at the end | Markers | Undisturbed p50 | p95 | max | 60 s or more |
|---|---|---|---|---|---|---|---|
| [1 Dry run](2026-12-30/1-dry-run/report.md) | 8 min | 0.2 million | 78, seen by the probe | 12.7 s | 15.9 s | 16.2 s | 0 |
| [2 Long run](2026-12-30/2-long-run/report.md) | 109 min | 3.7 million | 415, from the event log | 13.4 s | 16.5 s | 32.9 s | 4, all caught by the 60 s pipeline pause |
| [3 Continuation](2026-12-30/3-continuation/report.md) | 20 min | 4.4 million | 147, seen by the probe | 17.8 s | 24.7 s | 35.6 s | 6, all caught by the 45 s pipeline pause |

No marker was lost. A query after run 2 found every marker that run had published, 425 in all,
in Bronze, in the accepted changes and in the current state. The probe scored 415 of them and was
stopped before it could close the last ten. In run 3 the probe saw all 147 markers in the view.

What the disturbances cost, in run 3 with 4.4 million rows of state:

| Situation | Latency of the markers it touched |
|---|---|
| Normal traffic, for comparison | 12 to 27 s, 18 s median |
| Producer outage of one minute, pipeline idle | 11 to 20 s, 14 s median |
| Catch-up after a six-minute producer gap, a burst of about 160,000 events | 23 to 39 s |
| Replay of the last five minutes, every event a duplicate | 17 to 29 s |
| Pipeline paused for 45 s and resumed without a reset | 44 to 92 s for the markers the pause caught, 36 s right after |

A restart is the only thing that pushed a marker past 60 seconds: the six late markers of run 3
were published between eleven seconds before the pause and 22 seconds into it. The proposal
already says to test restarts separately and to agree how the app shows stale data during one.

### Correctness

| Check | Result |
|---|---|
| Messages read from the topic | 5,746,074 |
| Rejected by the expectation `valid_change` | 0 |
| Distinct changes | 4,683,375. The other 1,062,699 deliveries were repeats from replays and resumes |
| Records in the current state | 4,301,321, plus 104,489 tombstones of deleted records |
| Rows the merge inserted, summed over both runs | 4,405,810, exactly the state rows plus the tombstones |
| `dbt build` of the Bluesky models and tests | PASS=11, including `bsky_records_agree`: maintained state and read-time ranking agree on every business column |
| Order fixture protocol (`local/rt check-fixtures`) | 10 of 10 checks pass |
| Order markers through `ps_live_orders` | 8 of 8 visible in 12 to 14 s ([file](2026-12-30/orders-probe.csv)) |

### What the growing state costs

The current-state table grew from empty to 4.4 million rows. Every micro-batch has to find out
which of its keys already exist, so the merge slowed down as the table grew.

| State rows | Median merge time per micro-batch | Undisturbed marker latency, median | p95 |
|---|---|---|---|
| under 0.5 million | 2.5 s | 12.8 s | 15.1 s |
| 0.5 to 1 million | 3.4 s | 13.6 s | 16.2 s |
| 1 to 2 million | 3.1 s | 13.4 s | 15.4 s |
| 2 to 3 million | 3.4 s | 13.4 s | 16.1 s |
| 3 to 3.7 million | 3.9 s | 13.5 s | 20.9 s |
| 4.4 million, run 3 | 5.5 s | 17.8 s | 24.7 s |

The first five rows are from run 2. Run 3 packed three disturbances into twenty minutes and its
probe lookups had become slow, so part of its increase is load rather than size.

Reading is the other side of that trade. On the final data, with 5.7 million accepted changes
([file](2026-12-30/read-paths.json)):

| Query | Maintained state | Ranking the history at query time |
|---|---|---|
| One record by key | 0.9 s | 0.8 s |
| Records per collection, over everything | 0.8 s | 7.7 s |

A lookup by key costs the same on both paths, because the filter reaches the history before it is
ranked. An aggregate over everything has to rank the whole history first and took nine times as
long. That gap widens as the history grows, while maintained state pays on every write instead.
This is the comparison the proposal asks to benchmark on Databricks.

### Machine load

| Run | CPU busy, average | CPU busy, highest | Temperature, average | Temperature, highest |
|---|---|---|---|---|
| 1 Dry run | 34% | 73% | 65 °C | 75 °C |
| 2 Long run | 28% | 84% | 66 °C | 84 °C |
| 3 Continuation | 40% | 82% | 76 °C | 87 °C |

The watchdog stops everything at 95 °C. It did not have to.

### What went wrong

Run 2 stopped at its last step. The probe opened a new cursor for every lookup and never closed
one. The SQL endpoint kept all of them in memory, ran out of heap after 25 minutes and exited.
The pipeline was healthy for the remaining 84 minutes, but the probe saw nothing and the final
dbt check could not connect.

Three things came out of it:

- The probe now closes every cursor, and `run-test` restarts a service that stops on its own and
  writes the restart to the timeline.
- The latency of run 2 was recovered from the pipeline's event log, which needs no query
  ([how](../local-emulation.md#two-ways-to-measure-latency)). Where both measurements exist, the
  probe saw a marker about one second after the computed commit.
- Run 3 continued on the same data with the fixed probe, measured the disturbances again as a
  consumer sees them and ran the dbt checks over everything.

It is also a live example of a failure mode the proposal lists: one side looks healthy while the
consumer sees stale data. Only the missing markers showed it.

### Limits

- One machine, one evening, one feed. The percentiles describe these runs and nothing else.
- The probe polls about once per second. Its lookup took about one second on small tables and
  two to three seconds in run 3, which limits how precisely it can time a marker.
- Tombstones were never cleaned up, so a late event after a clean-up was not tested.
- The raw Bluesky data was deleted after the runs. The files in this folder hold aggregates and
  marker timestamps only.
