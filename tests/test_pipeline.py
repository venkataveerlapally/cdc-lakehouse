import json
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from lakehouse import contract as dc
from lakehouse import metrics, sink, transform

C = dc.load("contracts/transactions.yaml")
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
GOOD = {"id": 1, "account_id": "ACC00000001", "amount": "10.50", "currency": "USD",
        "status": "PENDING", "event_time": "2026-01-01T00:00:00.123456Z"}


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2)
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", False).getOrCreate())
    yield s
    s.stop()


def parsed(spark, events):
    rows = [(json.dumps({"id": k}), v if v is None or isinstance(v, str) else json.dumps(v),
             "t", 0, i, NOW) for i, (k, v) in enumerate(events)]
    df = spark.createDataFrame(rows, "key string, value string, topic string, partition int, "
                                     "offset bigint, timestamp timestamp")
    return transform.parse(df, C)


def ev(op="c", **change):
    return {"op": op, "after": None if op == "d" else {**GOOD, **change}, "source": {"ts_ms": 1}}


@pytest.mark.parametrize("change,expected", [
    ({}, []),
    ({"account_id": None}, ["account_id:required"]),
    ({"account_id": "bad"}, ["account_id:pattern"]),
    ({"amount": "-1.00"}, ["amount:min"]),
    ({"amount": "abc"}, ["amount:type"]),
    ({"currency": "XXX"}, ["currency:allowed"]),
    ({"status": "UNKNOWN", "amount": "0.00"}, ["amount:min", "status:allowed"]),
    ({"event_time": (NOW + timedelta(days=1)).isoformat()}, ["event_time:future"]),
    ({"new_column": "x"}, ["schema:extra_column"]),
])
def test_contract_rules(spark, change, expected):
    assert parsed(spark, [(1, ev(**change))]).first()["_violations"] == expected


def test_missing_column_is_caught(spark):
    after = {k: v for k, v in GOOD.items() if k != "currency"}
    assert parsed(spark, [(1, {**ev(), "after": after})]).first()["_violations"] == ["currency:required"]


def test_malformed_and_tombstone(spark):
    df = parsed(spark, [(1, "not json"), (1, None)])
    assert [r["_violations"] for r in df.collect()] == [["envelope:malformed"]]


def test_latest_valid_change_wins(spark):
    df = parsed(spark, [(1, ev()), (1, ev("u", status="SETTLED")), (1, ev("u", amount="-5.00")),
                        (2, ev(id=2)), (2, ev("d"))])
    got = {r["id"]: r for r in transform.latest_changes(df, C).collect()}
    assert (got[1]["status"], str(got[1]["amount"]), got[1]["_offset"]) == ("SETTLED", "10.50", 1)
    assert got[2]["_op"] == "d"
    assert [r["offset"] for r in transform.quarantined(df).collect()] == [2]


def test_iceberg_sql_parses(spark):
    parser = spark._jsparkSession.sessionState().sqlParser()
    for sql in [sink.merge_current(C), sink.merge_quarantine()] + sink.ddl(C):
        parser.parsePlan(sql)


def test_latency_percentiles():
    rows = [{"batch_id": 1, "committed_ms": 5000, "source_ts": [[1000, 1], [3000, 98], [4000, 1]]}]
    assert metrics.latency(rows, 0) == {"events": 100, "p50_s": 2.0, "p95_s": 2.0, "p99_s": 2.0, "max_s": 4.0}
