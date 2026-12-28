"""Iceberg DDL and MERGE statements. Every write is safe to replay."""

CURRENT = "lake.bank.transactions"
QUARANTINE = "lake.bank.quarantine"


def ddl(contract):
    cols = ", ".join("{} {}".format(c["name"], c["type"]) for c in contract["columns"])
    return [
        "CREATE NAMESPACE IF NOT EXISTS lake.bank",
        "CREATE TABLE IF NOT EXISTS {} ({}, _offset bigint, _source_ts_ms bigint) USING iceberg "
        "PARTITIONED BY (bucket(4, {})) TBLPROPERTIES ('format-version'='2', "
        "'write.merge.mode'='merge-on-read')".format(CURRENT, cols, contract["key"]),
        "CREATE TABLE IF NOT EXISTS {} (topic string, partition int, offset bigint, "
        "ingested_at timestamp, record_key bigint, op string, violations array<string>, "
        "payload string) USING iceberg TBLPROPERTIES ('format-version'='2')".format(QUARANTINE),
    ]


def merge_current(contract, source="changes"):
    key = contract["key"]
    names = [c["name"] for c in contract["columns"]] + ["_offset", "_source_ts_ms"]
    return """
MERGE INTO {t} t USING {s} s ON t.{k} = s.{k}
WHEN MATCHED AND s._op = 'd' AND s._offset >= t._offset THEN DELETE
WHEN MATCHED AND s._op <> 'd' AND s._offset >= t._offset THEN UPDATE SET {sets}
WHEN NOT MATCHED AND s._op <> 'd' THEN INSERT ({cols}) VALUES ({vals})""".format(
        t=CURRENT, s=source, k=key,
        sets=", ".join("t.{0} = s.{0}".format(n) for n in names),
        cols=", ".join(names), vals=", ".join("s." + n for n in names))


def merge_quarantine(source="bad"):
    return """
MERGE INTO {} t USING {} s
ON t.topic = s.topic AND t.partition = s.partition AND t.offset = s.offset
WHEN NOT MATCHED THEN INSERT *""".format(QUARANTINE, source)
