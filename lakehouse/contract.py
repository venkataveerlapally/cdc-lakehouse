"""Compile a YAML data contract into native Spark expressions (no Python UDFs)."""
import yaml
from pyspark.sql import functions as F


def load(path):
    with open(path) as f:
        contract = yaml.safe_load(f)
    names = [c["name"] for c in contract["columns"]]
    if len(names) != len(set(names)):
        raise ValueError("duplicate column in contract")
    if contract["key"] not in names:
        raise ValueError("key must be one of the contract columns")
    if contract.get("on_extra_columns", "quarantine") not in ("quarantine", "ignore"):
        raise ValueError("on_extra_columns must be 'quarantine' or 'ignore'")
    return contract


def violations(contract, row, now):
    """Array column of violated rules, e.g. ['amount:min']. Empty means the row is valid.

    row: map<string,string> column holding raw values, so a value that will not cast is
         reported as a type violation instead of silently becoming NULL.
    now: timestamp column used by max_future_minutes (event ingestion time, so replays agree).
    """
    checks = []

    def rule(name, failed):
        checks.append(F.when(failed, F.lit(name)))

    for col in contract["columns"]:
        name = col["name"]
        raw = row[name]
        value = raw.cast(col["type"])
        if col.get("required"):
            rule(name + ":required", raw.isNull())
        rule(name + ":type", raw.isNotNull() & value.isNull())
        if "min" in col:
            rule(name + ":min", value < F.lit(str(col["min"])).cast(col["type"]))
        if "max" in col:
            rule(name + ":max", value > F.lit(str(col["max"])).cast(col["type"]))
        if "allowed" in col:
            rule(name + ":allowed", ~raw.isin(col["allowed"]))
        if "pattern" in col:
            rule(name + ":pattern", ~raw.rlike(col["pattern"]))
        if "max_future_minutes" in col:
            limit = now + F.expr("INTERVAL {} MINUTES".format(int(col["max_future_minutes"])))
            rule(name + ":future", value > limit)
    if contract.get("on_extra_columns", "quarantine") == "quarantine":
        known = F.array(*[F.lit(c["name"]) for c in contract["columns"]])
        rule("schema:extra_column", F.size(F.array_except(F.map_keys(row), known)) > 0)
    return F.filter(F.array(*checks), lambda x: x.isNotNull())
