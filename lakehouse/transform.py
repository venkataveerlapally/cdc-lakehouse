"""Pure DataFrame logic: Debezium envelope -> valid changes + quarantine."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse.contract import violations


def parse(raw, contract):
    """raw: key, value (strings), topic, partition, offset, timestamp - the Kafka source shape."""
    key = contract["key"]
    events = raw.where(F.col("value").isNotNull()).select(
        "topic", "partition", "offset", "timestamp", "value",
        F.get_json_object("key", "$." + key).cast("bigint").alias("_key"),
        F.get_json_object("value", "$.op").alias("_op"),
        F.get_json_object("value", "$.source.ts_ms").cast("bigint").alias("_source_ts_ms"),
        F.from_json(F.get_json_object("value", "$.after"), "map<string,string>").alias("_after"),
    )
    empty = F.array().cast("array<string>")
    return events.withColumn(
        "_violations",
        F.when(F.col("_key").isNull() | F.col("_op").isNull()
               | ~F.col("_op").isin("c", "r", "u", "d"), F.array(F.lit("envelope:malformed")))
        # A delete has no 'after' image, so only the key matters.
        .when(F.col("_op") == "d", empty)
        .when(F.col("_after").isNull(), F.array(F.lit("envelope:malformed")))
        # Binding the map to a lambda variable parses the JSON once, not once per rule.
        .otherwise(F.transform(F.array("_after"),
                               lambda row: violations(contract, row, F.col("timestamp")))[0]),
    )


def quarantined(parsed):
    return parsed.where(F.size("_violations") > 0).select(
        "topic", "partition", "offset", F.col("timestamp").alias("ingested_at"),
        F.col("_key").alias("record_key"), F.col("_op").alias("op"),
        F.col("_violations").alias("violations"), F.col("value").alias("payload"))


def latest_changes(parsed, contract):
    """Last valid change per key.

    Debezium keys messages by primary key, so all changes to a row share a partition and
    the Kafka offset orders them. (Do not add partitions to a live topic.)
    """
    w = Window.partitionBy("_key").orderBy(F.col("offset").desc())
    cols = [F.col("_key").alias(c["name"]) if c["name"] == contract["key"]
            else F.col("_after")[c["name"]].cast(c["type"]).alias(c["name"])
            for c in contract["columns"]]
    return (parsed.where(F.size("_violations") == 0)
            .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select(*cols, "_op", F.col("offset").alias("_offset"), "_source_ts_ms"))
