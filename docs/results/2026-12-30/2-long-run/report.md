# Local test run run-20261230-193223

Started 2026-12-30 19:32:23 UTC, 109.1 minutes, outcome: failed.

## Marker latency seen by the consumer

Time from publishing a marker to the first SQL response that shows it in the dbt view. A marker the probe never saw counts as missing, whatever the reason.

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 415 | 322 | 322 | 22.41% | n/a | n/a | n/a | n/a |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 93 | 0 | 0 | 14.56 s | 36.84 s | 57.02 s | 57.02 s |
| disturbed | 322 | 322 | 322 | n/a | n/a | n/a | n/a |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 4.79 s | 36.62 s | 57.02 s |
| bronze_to_changes | 3.99 s | 4.92 s | 6.81 s |
| changes_to_view | 5.6 s | 9.27 s | 11.8 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| steady | 19:32:51 | 75.0 | 300 | 207 | n/a | n/a | n/a |
| producer_outage | 20:47:51 | 5.0 | 21 | 21 | n/a | n/a | n/a |
| catch_up_after_outage | 20:52:53 | 0.4 | 1 | 1 | n/a | n/a | n/a |
| steady_after_outage | 20:53:15 | 8.0 | 32 | 32 | n/a | n/a | n/a |
| replay_burst | 21:01:15 | 0.6 | 2 | 2 | n/a | n/a | n/a |
| steady_after_replay | 21:01:50 | 8.0 | 32 | 32 | n/a | n/a | n/a |
| pipeline_paused | 21:09:50 | 1.0 | 4 | 4 | n/a | n/a | n/a |
| pipeline_resumed | 21:10:50 | 0.1 | 1 | 1 | n/a | n/a | n/a |
| steady_after_restart | 21:10:57 | 8.0 | 22 | 22 | n/a | n/a | n/a |
| drain | 21:18:57 | 2.5 | 0 |  |  |  |  |

## Marker latency inside the pipeline

Time from publishing a marker to the commit of the current-state table, worked out from the micro-batch timings in the event log. It needs no query, so it also covers markers the probe could not observe. It leaves out the consumer's own query.

For the 93 markers both methods cover, the probe saw the marker 1.16 s after the computed commit at the median (-0.03 s at the 5th percentile, 24.96 s at the 95th).

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 415 | 0 | 4 | 99.04% | 13.29 s | 17.53 s | 52.1 s | 97.12 s |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 383 | 0 | 0 | 13.36 s | 16.54 s | 23.04 s | 32.94 s |
| disturbed | 32 | 0 | 4 | 12.68 s | 95.84 s | 97.12 s | 97.12 s |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 2.81 s | 4.8 s | 71.52 s |
| bronze_to_changes | 4.17 s | 5.69 s | 11.3 s |
| changes_to_view | 6.68 s | 9.38 s | 87.45 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| steady | 19:32:51 | 75.0 | 300 | 0 | 13.36 s | 15.91 s | 20.46 s |
| producer_outage | 20:47:51 | 5.0 | 21 | 0 | 11.77 s | 12.87 s | 13.15 s |
| catch_up_after_outage | 20:52:53 | 0.4 | 1 | 0 | 20.97 s | 20.97 s | 20.97 s |
| steady_after_outage | 20:53:15 | 8.0 | 32 | 0 | 12.92 s | 17.02 s | 18.76 s |
| replay_burst | 21:01:15 | 0.6 | 2 | 0 | 13.23 s | 13.79 s | 13.79 s |
| steady_after_replay | 21:01:50 | 8.0 | 32 | 0 | 13.36 s | 20.16 s | 95.84 s |
| pipeline_paused | 21:09:50 | 1.0 | 4 | 0 | 67.11 s | 97.12 s | 97.12 s |
| pipeline_resumed | 21:10:50 | 0.1 | 1 | 0 | 37.1 s | 37.1 s | 37.1 s |
| steady_after_restart | 21:10:57 | 8.0 | 22 | 0 | 15.02 s | 27.95 s | 32.94 s |
| drain | 21:18:57 | 2.5 | 0 |  |  |  |  |

## Feed

4,773,863 events received, 0 not delivered to Kafka, 3 connections. Median 438.6 events/s, peak 16904.3 events/s. Operations: {'create': 4659613, 'update': 18269, 'delete': 95981}.

## Pipeline flows

| flow | batches with data | rows | largest batch | p50 | p95 | max |
|---|---|---|---|---|---|---|
| ps_bsky_raw | 1558 | 4,774,283 | 93,212 | 416 ms | 1864 ms | 6800 ms |
| ps_bsky_changes | 1545 | 4,772,500 | 96,285 | 617 ms | 2307 ms | 7240 ms |
| ps_bsky_apply_changes | 1431 | 4,769,042 | 111,303 | 3575 ms | 5419 ms | 16279 ms |

## AUTO CDC stand-in

| flow | merges | p50 | p95 | max | p50 first quarter | p50 last quarter |
|---|---|---|---|---|---|---|
| ps_orders_apply_changes | 2 | 686 ms | 2011 ms | 2011 ms | 2011 ms | 686 ms |
| ps_bsky_apply_changes | 1432 | 3340 ms | 5143 ms | 15786 ms | 3082 ms | 3826 ms |

## Expectations

| counter | records |
|---|---|
| ps_order_changes.valid_change.passed_records | 0 |
| ps_order_changes.valid_change.failed_records | 0 |
| ps_bsky_changes.valid_change.passed_records | 4,772,500 |
| ps_bsky_changes.valid_change.failed_records | 0 |

## Machine

CPU busy 28% on average, 76% at p95, 84% at most. Highest temperature 84.0 C, highest load 11.59.
