#!/usr/bin/env bash
# Full pipeline: load ROWS transactions, then a steady stream, then verify. Results: state/results.json
set -euo pipefail
cd "$(dirname "$0")/.."
ROWS=${ROWS:-1000000}; RATE=${RATE:-200}; SECONDS_STEADY=${SECONDS_STEADY:-120}
if [ -e state/metrics.jsonl ]; then
  echo "state/ holds an earlier run. Clear it first: docker compose down -v && sudo rm -rf state"; exit 1
fi
mkdir -p state
docker compose up -d --build --wait postgres
docker compose up -d kafka connect spark
retry() { for _ in $(seq 60); do "$@" >/dev/null 2>&1 && return 0; sleep 3; done; echo "timed out: $*"; return 1; }
retry docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic bank.public.transactions --partitions 4 --replication-factor 1
retry curl -fsS localhost:8083/connectors
curl -fsS -X PUT -H 'Content-Type: application/json' --data @connector/postgres.json \
  localhost:8083/connectors/bank/config >/dev/null
running() { curl -fsS localhost:8083/connectors/bank/status | grep -q '"tasks":\[{[^]]*"state":"RUNNING"'; }
retry running
docker compose exec -d spark bash -c "bash scripts/submit.sh stream > /state/stream.log 2>&1"
docker compose exec -T spark python3 -m lakehouse.generate bulk --rows "$ROWS"
docker compose exec -T spark python3 -m lakehouse.metrics
docker compose exec -T spark python3 -m lakehouse.generate steady --rate "$RATE" --seconds "$SECONDS_STEADY"
docker compose exec -T spark python3 -m lakehouse.metrics
docker compose exec -T spark bash scripts/submit.sh verify
