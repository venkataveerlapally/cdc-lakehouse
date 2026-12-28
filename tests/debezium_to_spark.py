"""Integration run without Docker, Kafka or Iceberg.

Real Postgres WAL -> real Debezium engine (embedded) -> files -> the same Spark contract and
change logic the stream uses -> compared with the source table.

  PG_DSN=postgresql://postgres@localhost:5433/bank ROWS=1000000 python tests/debezium_to_spark.py
Needs an empty 'bank' database with wal_level=logical and sql/init.sql applied.
"""
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from urllib.parse import urlparse

import psycopg

from lakehouse.generate import DSN

OUT = os.path.abspath("state-local")
ROWS = os.environ.get("ROWS", "1000000")


def capture():
    from pydbzengine import BasePythonChangeHandler, DebeziumJsonEngine
    url = urlparse(DSN)
    with open("connector/postgres.json") as f:
        props = {k: v for k, v in json.load(f).items() if "converter" not in k}
    props.update({
        "name": "bank", "database.hostname": url.hostname, "database.port": str(url.port or 5432),
        "database.user": url.username, "database.password": url.password or "",
        "database.dbname": url.path.strip("/"),
        "offset.storage": "org.apache.kafka.connect.storage.MemoryOffsetBackingStore",
        "converter.schemas.enable": "false"})
    state = {"n": 0}
    out = open(os.path.join(OUT, "events.jsonl"), "w")

    class Handler(BasePythonChangeHandler):
        def handleJsonBatch(self, records):
            lines, now = [], time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            for r in records:
                lines.append(json.dumps({
                    "key": str(r.key()), "value": str(r.value()), "topic": str(r.destination()),
                    "partition": 0, "offset": state["n"], "timestamp": now}))
                state["n"] += 1
            out.write("\n".join(lines) + "\n")

    engine = DebeziumJsonEngine(properties=props, handler=Handler())
    threading.Thread(target=engine.run, daemon=True).start()
    with psycopg.connect(DSN, autocommit=True) as c:
        while not c.execute("SELECT 1 FROM pg_replication_slots WHERE active").fetchone():
            time.sleep(1)
        started = time.time()
        subprocess.run([sys.executable, "-m", "lakehouse.generate", "bulk", "--rows", ROWS], check=True)
        expected = c.execute("SELECT sum(events) FROM load_log").fetchone()[0]
        while state["n"] < expected:
            if time.time() - started > 1800:
                sys.exit("capture timed out at {} of {}".format(state["n"], expected))
            time.sleep(1)
        time.sleep(3)
        assert state["n"] == expected, "more events than changes"
    out.close()
    print("Debezium captured {:,} events in {:.0f}s".format(state["n"], time.time() - started), flush=True)
    os._exit(0)  # the embedded JVM must not share a process with Spark


def process():
    from pyspark.sql import SparkSession

    from lakehouse import contract as dc
    from lakehouse import transform, verify
    spark = (SparkSession.builder.master("local[*]").config("spark.driver.memory", "3g")
             .config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", False)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    contract = dc.load("contracts/transactions.yaml")
    raw = spark.read.schema("key string, value string, topic string, partition int, offset bigint, "
                            "timestamp timestamp").json(os.path.join(OUT, "events.jsonl"))
    started = time.time()
    parsed = transform.parse(raw, contract)
    for name, df in (("changes", transform.latest_changes(parsed, contract)),
                     ("bad", transform.quarantined(parsed))):
        df.write.mode("overwrite").parquet(os.path.join(OUT, name))
        spark.read.parquet(os.path.join(OUT, name)).createOrReplaceTempView(name)
    spark.sql("SELECT * FROM changes WHERE _op <> 'd'").createOrReplaceTempView("current")
    seconds = time.time() - started
    result, _ = verify.check(spark, "current", "bad")
    result["spark_seconds"] = round(seconds, 1)
    print(json.dumps(result, indent=2))
    with open(os.path.join(OUT, "results.json"), "w") as f:
        json.dump(result, f, indent=2)
    sys.exit(0 if verify.ok(result) else 1)


if __name__ == "__main__":
    if sys.argv[1:] == ["capture"]:
        capture()
    elif sys.argv[1:] == ["process"]:
        process()
    else:
        shutil.rmtree(OUT, ignore_errors=True)
        os.makedirs(OUT)
        for step in ("capture", "process"):
            subprocess.run([sys.executable, __file__, step], check=True)
