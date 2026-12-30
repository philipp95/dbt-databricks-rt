"""Score a closed canary run. Include every marker, even if never observed."""

import csv
import math
import sys


def summarize(rows):
    lags, seen = [], set()
    for row in rows:
        key = row["marker_id"].strip()
        if not key or key in seen:
            raise ValueError(f"Empty or repeated marker {key!r}")
        seen.add(key)
        start = int(row["produced_ms"])
        end = row["visible_ms"].strip()
        delay = int(end) - start if end else math.inf
        if delay < 0:
            raise ValueError(f"Negative delay for {key}, check clocks")
        lags.append(delay)
    if not lags:
        raise ValueError("No markers")
    lags.sort()
    n = len(lags)
    missing = sum(math.isinf(x) for x in lags)
    late = sum(x >= 60000 for x in lags)
    print(f"markers={n} missing={missing} late_or_missing={late} within_60s={(n - late) / n:.2%}")
    for p in (50, 95, 99, 100):
        ms = lags[math.ceil(p * n / 100) - 1]
        print(f"p{p}:", "unobserved" if math.isinf(ms) else f"{ms / 1000:.3f}s")
    return late


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python local/score.py observations.csv")
    with open(sys.argv[1], newline="", encoding="utf-8-sig") as source:
        late = summarize(csv.DictReader(source))
    sys.exit(1 if late else 0)
