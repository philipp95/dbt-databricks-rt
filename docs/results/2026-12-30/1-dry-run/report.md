# Local test run run-20261230-192033

Started 2026-12-30 19:20:33 UTC, 7.9 minutes, outcome: done.

## Marker latency seen by the consumer

Time from publishing a marker to the first SQL response that shows it in the dbt view. A marker the probe never saw counts as missing, whatever the reason.

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 78 | 0 | 0 | 100.00% | 13.05 s | 40.11 s | 55.42 s | 55.42 s |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 49 | 0 | 0 | 12.74 s | 15.89 s | 16.21 s | 16.21 s |
| disturbed | 29 | 0 | 0 | 13.47 s | 50.12 s | 55.42 s | 55.42 s |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 4.21 s | 17.17 s | 32.18 s |
| bronze_to_changes | 4.11 s | 4.96 s | 33.19 s |
| changes_to_view | 5.09 s | 8.4 s | 46.13 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| steady | 19:21:02 | 2.0 | 24 | 0 | 12.74 s | 15.52 s | 15.83 s |
| producer_outage | 19:23:02 | 0.5 | 7 | 0 | 12.25 s | 14.37 s | 14.37 s |
| catch_up_after_outage | 19:23:34 | 0.2 | 2 | 0 | 12.89 s | 12.93 s | 12.93 s |
| steady_after_outage | 19:23:46 | 1.0 | 12 | 0 | 13.36 s | 16.21 s | 16.21 s |
| replay_burst | 19:24:46 | 0.2 | 3 | 0 | 14.25 s | 14.43 s | 14.43 s |
| steady_after_replay | 19:25:01 | 1.0 | 12 | 0 | 12.82 s | 55.42 s | 55.42 s |
| pipeline_paused | 19:26:01 | 0.4 | 4 | 0 | 35.11 s | 45.12 s | 45.12 s |
| pipeline_resumed | 19:26:22 | 0.1 | 2 | 0 | 20.1 s | 25.11 s | 25.11 s |
| steady_after_restart | 19:26:29 | 1.0 | 12 | 0 | 11.47 s | 17.4 s | 17.4 s |
| drain | 19:27:29 | 0.9 | 0 |  |  |  |  |

## Marker latency inside the pipeline

Time from publishing a marker to the commit of the current-state table, worked out from the micro-batch timings in the event log. It needs no query, so it also covers markers the probe could not observe. It leaves out the consumer's own query.

For the 78 markers both methods cover, the probe saw the marker 0.78 s after the computed commit at the median (-6.95 s at the 5th percentile, 1.56 s at the 95th).

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 78 | 0 | 0 | 100.00% | 12.88 s | 45.85 s | 50.85 s | 50.85 s |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 49 | 0 | 0 | 12.42 s | 21.35 s | 22.55 s | 22.55 s |
| disturbed | 29 | 0 | 0 | 13.52 s | 50.41 s | 50.85 s | 50.85 s |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 2.73 s | 17.79 s | 32.79 s |
| bronze_to_changes | 4.17 s | 8.19 s | 36.24 s |
| changes_to_view | 5.88 s | 12.26 s | 40.76 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| steady | 19:21:02 | 2.0 | 24 | 0 | 12.11 s | 14.05 s | 14.38 s |
| producer_outage | 19:23:02 | 0.5 | 7 | 0 | 11.21 s | 13.33 s | 13.33 s |
| catch_up_after_outage | 19:23:34 | 0.2 | 2 | 0 | 11.86 s | 12.26 s | 12.26 s |
| steady_after_outage | 19:23:46 | 1.0 | 12 | 0 | 12.59 s | 14.86 s | 14.86 s |
| replay_burst | 19:24:46 | 0.2 | 3 | 0 | 13.18 s | 13.54 s | 13.54 s |
| steady_after_replay | 19:25:01 | 1.0 | 12 | 0 | 11.91 s | 50.41 s | 50.41 s |
| pipeline_paused | 19:26:01 | 0.4 | 4 | 0 | 40.85 s | 50.85 s | 50.85 s |
| pipeline_resumed | 19:26:22 | 0.1 | 2 | 0 | 25.84 s | 30.84 s | 30.84 s |
| steady_after_restart | 19:26:29 | 1.0 | 12 | 0 | 17.81 s | 22.73 s | 22.73 s |
| drain | 19:27:29 | 0.9 | 0 |  |  |  |  |

## Feed

242,666 events received, 0 not delivered to Kafka, 3 connections. Median 453.5 events/s, peak 3091.3 events/s. Operations: {'create': 230262, 'delete': 11231, 'update': 1173}.

## Pipeline flows

| flow | batches with data | rows | largest batch | p50 | p95 | max |
|---|---|---|---|---|---|---|
| ps_bsky_raw | 93 | 242,744 | 27,912 | 514 ms | 1985 ms | 7472 ms |
| ps_bsky_changes | 89 | 242,744 | 27,912 | 670 ms | 4483 ms | 7678 ms |
| ps_bsky_apply_changes | 84 | 242,744 | 27,912 | 2513 ms | 5447 ms | 12302 ms |

## AUTO CDC stand-in

| flow | merges | p50 | p95 | max | p50 first quarter | p50 last quarter |
|---|---|---|---|---|---|---|
| ps_orders_apply_changes | 2 | 554 ms | 2073 ms | 2073 ms | 2073 ms | 554 ms |
| ps_bsky_apply_changes | 86 | 2340 ms | 5274 ms | 11500 ms | 2413 ms | 4678 ms |

## Expectations

| counter | records |
|---|---|
| ps_order_changes.valid_change.passed_records | 0 |
| ps_order_changes.valid_change.failed_records | 0 |
| ps_bsky_changes.valid_change.passed_records | 242,744 |
| ps_bsky_changes.valid_change.failed_records | 0 |

## Row counts at the end

| relation | rows |
|---|---|
| raw_messages | 242,744 |
| accepted_changes | 242,744 |
| distinct_changes | 217,035 |
| current_records | 204,639 |
| tombstones | 10,562 |

## dbt build

PASS=11 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=11

## Machine

CPU busy 34% on average, 55% at p95, 73% at most. Highest temperature 75.0 C, highest load 7.34.
