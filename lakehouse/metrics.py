"""Wait for the stream to catch up, and turn batch metrics into measured numbers."""
import json
import os
import sys
import time

import psycopg

from lakehouse.generate import DSN

PATH = os.path.join(os.environ.get("STATE_DIR", "/state"), "metrics.jsonl")


def batches(path=PATH):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        rows = [json.loads(line) for line in f if line.endswith("\n")]
    return list({r["batch_id"]: r for r in rows}.values())  # a replayed batch counts once


def percentile(pairs, q):
    """pairs: [(value, weight)]"""
    pairs = sorted(pairs)
    target, seen = q * sum(w for _, w in pairs), 0
    for value, weight in pairs:
        seen += weight
        if seen >= target:
            return value


def latency(rows, since_ms):
    pairs = [(b["committed_ms"] - ts, n) for b in rows for ts, n in b["source_ts"]
             if ts >= since_ms]
    if not pairs:
        return None
    return {"events": sum(n for _, n in pairs),
            **{k: round(percentile(pairs, q) / 1000, 1)
               for k, q in (("p50_s", .5), ("p95_s", .95), ("p99_s", .99), ("max_s", 1))}}


def wait(timeout=3600):
    with psycopg.connect(DSN) as c:
        expected = c.execute("SELECT sum(events) FROM load_log").fetchone()[0]
    deadline = time.time() + timeout
    while time.time() < deadline:
        seen = sum(b["events"] for b in batches())
        print("processed {:,} / {:,}".format(seen, expected), flush=True)
        if seen >= expected:
            return
        time.sleep(5)
    sys.exit("timed out waiting for the stream")


if __name__ == "__main__":
    wait()
