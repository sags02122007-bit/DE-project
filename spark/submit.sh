#!/usr/bin/env bash
set -euo pipefail
script=$1
shift
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-spark://spark-master:7077}" \
  --deploy-mode client \
  --name "$(basename "$script" .py)" \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.driver.host="${SPARK_DRIVER_HOST:-ubuntu-vm}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.ui.enabled=false \
  --py-files "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.py" \
  "$script" "$@"
