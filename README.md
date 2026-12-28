# Real-Time CDC Lakehouse with Data Contracts

Streams row-level changes from Postgres into Apache Iceberg, and stops bad records at a data contract.

```
Postgres WAL -> Debezium -> Kafka -> Spark Structured Streaming -> data contract -> Iceberg: transactions
                                                                        \-> Iceberg: quarantine
```

## Run it

Needs Docker, about 10 GB of free memory, and internet access. On a smaller laptop, push the
repo to GitHub: the `pipeline` workflow runs everything on a hosted runner.

```bash
bash scripts/run_e2e.sh                       # 1M transactions, then 200/s for 2 minutes
ROWS=50000 bash scripts/run_e2e.sh            # quick version
docker compose down -v && sudo rm -rf state   # reset
```

Results are written to `state/results.json`.

## Results

| Run | Status |
|---|---|
| Postgres -> Debezium (embedded) -> Spark contract and change logic, 1M transactions | Measured, below |
| Full stack with Kafka and Iceberg, including end-to-end latency | **Not run yet.** Fill in from `state/results.json` |

Measured on 2 vCPU / 8 GB with `tests/debezium_to_spark.py`:

| | |
|---|---|
| Change events | 1,060,000 (1M inserts, 50k updates, 10k deletes) |
| Final rows vs. source | 988,000 = 988,000, content hash matches |
| Planted defects caught | 2,000 of 2,000, with 0 false positives |
| Debezium capture | 33 s |
| Spark processing | 55 s |

The data is synthetic. The 99.8% contract pass rate follows from planting defects in 0.2% of
rows, so it is a setting, not an achievement. The result is that every planted defect was caught.

## Design decisions

- **Ordering:** messages are keyed by primary key, so every change to a row lands in one Kafka
  partition and the offset orders them. Do not add partitions to a live topic.
- **Replays:** Kafka delivery is at-least-once. `MERGE` only applies a change whose offset is not
  older than the stored one, and quarantine rows are keyed by topic/partition/offset, so
  replaying a failed batch does not create duplicates.
- **Contract:** `contracts/transactions.yaml` compiles to native Spark expressions, not Python UDFs.
  Values arrive as strings, so a failed cast is reported instead of becoming NULL.
- **Bad updates:** an update that breaks the contract is quarantined and the last valid version stays.
- **Schema drift:** an unexpected column quarantines the row (`on_extra_columns: ignore` turns this off).
- **Merge-on-read:** small frequent merges write delete files instead of rewriting data files.

## Known limits

- One table, one broker, local disk. No schema registry, orchestration or alerting.
- No scheduled Iceberg compaction or snapshot expiry; a long-running deployment needs both.
- Demo credentials only.

## Tests

```bash
pip install -r requirements-dev.txt
PYTHONPATH=. pytest -q tests
```
