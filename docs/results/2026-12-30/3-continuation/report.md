# Local test run run-20261230-212424

Started 2026-12-30 21:24:24 UTC, 19.7 minutes, outcome: done.

## Marker latency seen by the consumer

Time from publishing a marker to the first SQL response that shows it in the dbt view. A marker the probe never saw counts as missing, whatever the reason.

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 147 | 0 | 6 | 95.92% | 18.32 s | 50.62 s | 84.76 s | 92.27 s |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 110 | 0 | 0 | 17.77 s | 24.73 s | 29.88 s | 35.61 s |
| disturbed | 37 | 0 | 6 | 21.43 s | 84.76 s | 92.27 s | 92.27 s |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 6.05 s | 13.92 s | 56.42 s |
| bronze_to_changes | 4.0 s | 7.24 s | 56.42 s |
| changes_to_view | 8.4 s | 21.11 s | 74.8 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| catch_up_after_outage | 21:24:51 | 0.5 | 5 | 0 | 31.72 s | 39.06 s | 39.06 s |
| steady | 21:25:23 | 5.0 | 43 | 0 | 18.45 s | 23.08 s | 27.26 s |
| producer_outage | 21:30:23 | 1.0 | 9 | 0 | 14.24 s | 19.72 s | 19.72 s |
| catch_up_after_outage | 21:31:25 | 0.2 | 1 | 0 | 21.17 s | 21.17 s | 21.17 s |
| steady_after_outage | 21:31:37 | 3.0 | 26 | 0 | 16.48 s | 20.45 s | 20.71 s |
| replay_burst | 21:34:37 | 0.4 | 3 | 0 | 23.64 s | 28.63 s | 28.63 s |
| steady_after_replay | 21:35:01 | 3.0 | 26 | 0 | 16.97 s | 83.0 s | 92.27 s |
| pipeline_paused | 21:38:01 | 0.8 | 7 | 0 | 64.81 s | 84.76 s | 84.76 s |
| pipeline_resumed | 21:38:47 | 0.1 | 1 | 0 | 35.78 s | 35.78 s | 35.78 s |
| steady_after_restart | 21:38:55 | 3.0 | 26 | 0 | 20.57 s | 29.88 s | 35.61 s |
| drain | 21:41:55 | 1.2 | 0 |  |  |  |  |

## Marker latency inside the pipeline

Time from publishing a marker to the commit of the current-state table, worked out from the micro-batch timings in the event log. It needs no query, so it also covers markers the probe could not observe. It leaves out the consumer's own query.

For the 147 markers both methods cover, the probe saw the marker 0.85 s after the computed commit at the median (-10.43 s at the 5th percentile, 2.93 s at the 95th).

| markers | missing | 60 s or more | within 60 s | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| 147 | 0 | 6 | 95.92% | 17.91 s | 51.91 s | 86.06 s | 93.57 s |

Undisturbed: published in a steady phase and visible before that phase ended. Disturbed: every other marker, including those caught by an outage, a burst or a restart.

| traffic | markers | missing | 60 s or more | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| undisturbed | 111 | 0 | 0 | 17.16 s | 29.64 s | 32.73 s | 35.12 s |
| disturbed | 36 | 0 | 6 | 21.72 s | 86.06 s | 93.57 s | 93.57 s |

| stage | p50 | p95 | max |
|---|---|---|---|
| publish_to_bronze | 3.33 s | 8.36 s | 57.34 s |
| bronze_to_changes | 4.4 s | 8.36 s | 60.66 s |
| changes_to_view | 10.1 s | 23.02 s | 77.66 s |

| phase | started (UTC) | minutes | markers | missing | p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| catch_up_after_outage | 21:24:51 | 0.5 | 5 | 0 | 38.63 s | 44.45 s | 44.45 s |
| steady | 21:25:23 | 5.0 | 43 | 0 | 18.49 s | 24.89 s | 27.71 s |
| producer_outage | 21:30:23 | 1.0 | 9 | 0 | 12.87 s | 18.54 s | 18.54 s |
| catch_up_after_outage | 21:31:25 | 0.2 | 1 | 0 | 18.25 s | 18.25 s | 18.25 s |
| steady_after_outage | 21:31:37 | 3.0 | 26 | 0 | 15.17 s | 18.08 s | 18.37 s |
| replay_burst | 21:34:37 | 0.4 | 3 | 0 | 21.27 s | 26.26 s | 26.26 s |
| steady_after_replay | 21:35:01 | 3.0 | 26 | 0 | 15.88 s | 84.18 s | 93.57 s |
| pipeline_paused | 21:38:01 | 0.8 | 7 | 0 | 66.11 s | 86.06 s | 86.06 s |
| pipeline_resumed | 21:38:47 | 0.1 | 1 | 0 | 37.08 s | 37.08 s | 37.08 s |
| steady_after_restart | 21:38:55 | 3.0 | 26 | 0 | 24.82 s | 32.73 s | 35.12 s |
| drain | 21:41:55 | 1.2 | 0 |  |  |  |  |

## Feed

858,704 events received, 0 not delivered to Kafka, 2 connections. Median 442.2 events/s, peak 13000.4 events/s. Operations: {'create': 839515, 'delete': 16019, 'update': 3170}.

## Pipeline flows

| flow | batches with data | rows | largest batch | p50 | p95 | max |
|---|---|---|---|---|---|---|
| ps_bsky_raw | 243 | 971,791 | 67,672 | 707 ms | 4005 ms | 7178 ms |
| ps_bsky_changes | 234 | 973,574 | 67,672 | 1031 ms | 5170 ms | 8659 ms |
| ps_bsky_apply_changes | 144 | 977,032 | 114,193 | 5870 ms | 12288 ms | 19034 ms |

## AUTO CDC stand-in

| flow | merges | p50 | p95 | max | p50 first quarter | p50 last quarter |
|---|---|---|---|---|---|---|
| ps_bsky_apply_changes | 144 | 5539 ms | 11723 ms | 18588 ms | 7646 ms | 7826 ms |

## Expectations

| counter | records |
|---|---|
| ps_bsky_changes.valid_change.passed_records | 973,574 |
| ps_bsky_changes.valid_change.failed_records | 0 |

## Row counts at the end

| relation | rows |
|---|---|
| raw_messages | 5,746,074 |
| accepted_changes | 5,746,074 |
| distinct_changes | 4,683,375 |
| current_records | 4,301,321 |
| tombstones | 104,489 |

## dbt build

PASS=11 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=11

## Machine

CPU busy 40% on average, 60% at p95, 82% at most. Highest temperature 87.0 C, highest load 6.73.
