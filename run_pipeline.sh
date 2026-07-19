#!/usr/bin/env bash
# Runs the full pipeline end-to-end against the local Docker Compose stack.
# For a full real-data run, download the Kaggle dataset into data/raw/ first
# and swap `data/sample` for `data/raw` below.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> 1. Generating sample data (skip this and use data/raw/ for the real 2GB dataset)"
python3 scripts/generate_sample_data.py --out data/sample

echo "==> 2. Starting Spark + ClickHouse"
docker compose up -d

echo "==> Waiting for Spark master to be ready..."
sleep 10

echo "==> 3. Running the PySpark ETL job inside the cluster"
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/etl_job.py \
  --input /data/sample \
  --output /data/lake

echo "==> 4. Loading the Parquet lake into ClickHouse"
python3 clickhouse/load_to_olap.py --lake-path ./data/lake --all

echo "==> 5. Running the Spark vs ClickHouse benchmark"
python3 benchmarks/benchmark_queries.py --lake-path ./data/lake

echo "Done. Explore analytics/queries.sql or: docker exec -it clickhouse clickhouse-client"
