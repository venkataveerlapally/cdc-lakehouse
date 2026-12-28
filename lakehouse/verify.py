"""Prove the lakehouse equals the source: row counts, content hash, and defect-by-defect scoring."""
import json
import os
import sys

import psycopg

from lakehouse.generate import DSN

PG = """SELECT count(*), coalesce(sum(('x' || substr(md5(concat_ws('|', id, account_id, amount,
  currency, status, (extract(epoch FROM event_time) * 1000000)::bigint)), 1, 8))::bit(32)::bigint), 0)
  FROM transactions WHERE id NOT IN (SELECT id FROM injected_defects)"""
SPARK = """SELECT count(*), coalesce(sum(cast(conv(substr(md5(concat_ws('|', id, account_id, amount,
  currency, status, unix_micros(event_time))), 1, 8), 16, 10) AS bigint)), 0) FROM {}"""


def check(spark, current, quarantine):
    with psycopg.connect(DSN) as c:
        source = c.execute(PG).fetchone()
        planted = {(i, k) for i, k in c.execute("SELECT id, kind FROM injected_defects")}
        phases = {p: {"events": n, "start_ms": int(s.timestamp() * 1000)}
                  for p, n, s in c.execute("SELECT phase, events, started_at FROM load_log")}
    lake = spark.sql(SPARK.format(current)).first()
    caught = {(r[0], r[1]) for r in spark.sql(
        "SELECT record_key, explode(violations) FROM " + quarantine).collect()}
    events = sum(p["events"] for p in phases.values())
    return {
        "change_events": events,
        "source_rows_expected": source[0], "lake_rows": lake[0],
        "content_hash_match": tuple(map(int, source)) == tuple(map(int, lake)),
        "defects_planted": len(planted), "defects_caught": len(planted & caught),
        "false_positives": len(caught - planted),
        "contract_pass_rate": round(1 - len(caught) / max(events, 1), 5),
    }, phases


def ok(r):
    return (r["content_hash_match"] and r["false_positives"] == 0
            and r["defects_caught"] == r["defects_planted"])


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    from lakehouse import metrics, sink
    session = SparkSession.builder.appName("verify").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    result, phases = check(session, sink.CURRENT, sink.QUARANTINE)
    if "steady" in phases:
        result["steady_latency"] = metrics.latency(metrics.batches(), phases["steady"]["start_ms"])
    print(json.dumps(result, indent=2))
    with open(os.path.join(os.environ.get("STATE_DIR", "/state"), "results.json"), "w") as f:
        json.dump(result, f, indent=2)
    sys.exit(0 if ok(result) else 1)
