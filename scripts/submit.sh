#!/usr/bin/env bash
# Run a script from lakehouse/ on Spark with Kafka + Iceberg.
set -euo pipefail
exec /opt/spark/bin/spark-submit --master "local[*]" --driver-memory "${DRIVER_MEMORY:-3g}" \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.jars.ivy=/ivy \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=/state/warehouse \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.enabled=false \
  "/app/lakehouse/$1.py"
