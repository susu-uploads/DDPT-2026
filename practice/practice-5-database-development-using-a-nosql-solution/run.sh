#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
exec spark-submit --master spark://localhost:7077 \
    --conf spark.pyspark.python="$PWD/.venv/bin/python" \
    --conf spark.sql.shuffle.partitions=4 \
    --conf spark.ui.showConsoleProgress=false \
    --executor-memory 2g "$1"
