"""Synthetic bank transactions with a known set of planted defects.

  python -m lakehouse.generate bulk --rows 1000000
  python -m lakehouse.generate steady --rate 200 --seconds 120

Every DEFECT_EVERY-th row is broken on purpose (default 1 in 500 = 0.2%), so the contract
pass rate is an INPUT of this benchmark. What is measured is whether each one is caught.
"""
import argparse
import os
import time

import psycopg

DSN = os.environ.get("PG_DSN", "postgresql://postgres:postgres@postgres:5432/bank")
INSERT = """
WITH src AS (
  SELECT i, CASE WHEN i %% %(every)s = 0 THEN (i / %(every)s) %% 5 END AS bad
  FROM generate_series(%(lo)s::bigint, %(hi)s::bigint) i
), ins AS (
  INSERT INTO transactions
  SELECT i,
    CASE WHEN bad = 0 THEN NULL ELSE 'ACC' || lpad((i * 7919 %% 50000)::text, 8, '0') END,
    CASE WHEN bad = 1 THEN -1 ELSE 1 END * (1 + (i * 104729 %% 500000) / 100.0)::numeric(12,2),
    CASE WHEN bad = 2 THEN 'XXX' ELSE (ARRAY['USD','EUR','GBP','INR'])[1 + i %% 4] END,
    CASE WHEN bad = 3 THEN 'UNKNOWN' ELSE 'PENDING' END,
    now() + CASE WHEN bad = 4 THEN interval '400 days' ELSE interval '0' END
  FROM src
)
INSERT INTO injected_defects
SELECT i, (ARRAY['account_id:required','amount:min','currency:allowed',
                 'status:allowed','event_time:future'])[bad + 1]
FROM src WHERE bad IS NOT NULL"""


def log(conn, phase, events, started):
    conn.execute("INSERT INTO load_log VALUES (%s, %s, to_timestamp(%s), clock_timestamp())",
                 (phase, events, started))
    conn.commit()
    print("{}: {:,} change events in {:.1f}s".format(phase, events, time.time() - started))


def bulk(conn, rows, every, chunk=50000):
    started, events = time.time(), 0
    for lo in range(1, rows + 1, chunk):
        hi = min(lo + chunk - 1, rows)
        conn.execute(INSERT, {"lo": lo, "hi": hi, "every": every})
        conn.commit()
        events += hi - lo + 1
    good = "id NOT IN (SELECT id FROM injected_defects)"
    # Settle 5% of rows and delete 1%, so updates and deletes are exercised too.
    events += conn.execute("UPDATE transactions SET status = 'SETTLED', event_time = now() "
                           "WHERE id %% 20 = 1 AND " + good, ()).rowcount
    conn.commit()
    events += conn.execute("DELETE FROM transactions WHERE id %% 100 = 2 AND " + good, ()).rowcount
    conn.commit()
    log(conn, "bulk", events, started)


def steady(conn, rate, seconds, every):
    nxt = conn.execute("SELECT coalesce(max(id), 0) + 1 FROM transactions").fetchone()[0]
    started, events, per_tick = time.time(), 0, max(1, rate // 10)
    for tick in range(seconds * 10):
        conn.execute(INSERT, {"lo": nxt, "hi": nxt + per_tick - 1, "every": every})
        conn.commit()
        nxt += per_tick
        events += per_tick
        time.sleep(max(0, started + (tick + 1) / 10 - time.time()))
    log(conn, "steady", events, started)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["bulk", "steady"])
    p.add_argument("--rows", type=int, default=1000000)
    p.add_argument("--rate", type=int, default=200)
    p.add_argument("--seconds", type=int, default=120)
    p.add_argument("--defect-every", type=int, default=500)
    a = p.parse_args()
    with psycopg.connect(DSN) as c:
        if a.mode == "bulk":
            bulk(c, a.rows, a.defect_every)
        else:
            steady(c, a.rate, a.seconds, a.defect_every)
