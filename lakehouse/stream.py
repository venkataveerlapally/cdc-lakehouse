"""Kafka -> data contract -> Iceberg, as one Structured Streaming job."""
import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import contract as dc
from lakehouse import sink, transform

STATE = os.environ.get("STATE_DIR", "/state")
METRICS = os.path.join(STATE, "metrics.jsonl")


def main():
    contract = dc.load(os.environ.get("CONTRACT", "contracts/transactions.yaml"))
    spark = SparkSession.builder.appName("cdc-lakehouse").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for statement in sink.ddl(contract):
        spark.sql(statement)

    def process(batch, batch_id):
        started = time.time()
        parsed = transform.parse(batch, contract).persist()
        try:
            stats = parsed.agg(
                F.count("*").alias("n"),
                F.sum((F.size("_violations") > 0).cast("int")).alias("bad")).first()
            if not stats["n"]:
                return
            if stats["bad"]:
                transform.quarantined(parsed).createOrReplaceGlobalTempView("bad")
                spark.sql(sink.merge_quarantine("global_temp.bad"))
            transform.latest_changes(parsed, contract).createOrReplaceGlobalTempView("changes")
            spark.sql(sink.merge_current(contract, "global_temp.changes"))
            committed_ms = int(time.time() * 1000)  # rows are queryable from here
            # Source commit times in 100 ms buckets: exact enough for percentiles, tiny on disk.
            hist = (parsed.groupBy((F.floor(F.col("_source_ts_ms") / 100) * 100).alias("ts"))
                    .count().collect())
            with open(METRICS, "a") as f:
                f.write(json.dumps({
                    "batch_id": batch_id, "events": stats["n"], "quarantined": stats["bad"],
                    "seconds": round(time.time() - started, 3), "committed_ms": committed_ms,
                    "source_ts": [[r["ts"], r["count"]] for r in hist]}) + "\n")
        finally:
            parsed.unpersist()

    (spark.readStream.format("kafka")
     .option("kafka.bootstrap.servers", os.environ.get("KAFKA", "kafka:9092"))
     .option("subscribe", "bank.public.transactions")
     .option("startingOffsets", "earliest")
     .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS", "250000"))
     .load()
     .selectExpr("CAST(key AS STRING) key", "CAST(value AS STRING) value",
                 "topic", "partition", "offset", "timestamp")
     .writeStream.foreachBatch(process)
     .option("checkpointLocation", os.path.join(STATE, "checkpoint"))
     .trigger(processingTime=os.environ.get("TRIGGER", "1 second"))
     .start().awaitTermination())


if __name__ == "__main__":
    main()
