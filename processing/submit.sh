#!/usr/bin/env bash
# Entry point: submit a job script from /opt/gdelt/jobs.
#   submit.sh <job.py> [job args...]
# SPARK_MASTER: local[*] (default) | k8s://https://kubernetes.default.svc:443
# When running on Kubernetes the driver runs in this pod (client mode) and
# executors are launched as pods (count: EXECUTORS).
set -euo pipefail
JOB=$1; shift
MASTER=${SPARK_MASTER:-local[*]}
ARGS=(--master "$MASTER" --conf spark.ui.showConsoleProgress=false
      --py-files /opt/gdelt/jobs/gdelt_common.py,/opt/gdelt/jobs/stream_gold.py)
if [[ $MASTER == k8s://* ]]; then
  ARGS+=(--deploy-mode client
    --conf spark.kubernetes.namespace="${POD_NAMESPACE:-gdelt}"
    --conf spark.kubernetes.container.image="${SPARK_IMAGE:-gdelt-spark:0.1.0}"
    --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent
    --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark
    --conf spark.kubernetes.driver.pod.name="$POD_NAME"
    --conf spark.kubernetes.executor.podNamePrefix="${EXECUTOR_PREFIX:-$POD_NAME}"
    --conf spark.driver.host="$POD_IP" --conf spark.driver.bindAddress=0.0.0.0
    --conf spark.driver.port=7078 --conf spark.blockManager.port=7079
    --conf spark.executor.instances="${EXECUTORS:-2}"
    --conf spark.executor.cores="${EXECUTOR_CORES:-1}"
    --conf spark.executor.memory="${EXECUTOR_MEMORY:-1g}"
    --conf spark.kubernetes.executor.request.cores="${EXECUTOR_REQUEST_CORES:-500m}"
    --conf spark.kubernetes.executor.label.app=spark-executor
    --conf spark.kubernetes.executor.label.gdelt-job="${JOB%.py}"
    # executors write to ClickHouse directly (foreachPartition); password from the Secret
    --conf spark.executorEnv.CLICKHOUSE_URL="${CLICKHOUSE_URL:-}"
    --conf spark.executorEnv.CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
    --conf spark.executorEnv.CLICKHOUSE_DB="${CLICKHOUSE_DB:-gdelt}"
    --conf spark.kubernetes.executor.secretKeyRef.CLICKHOUSE_PASSWORD=clickhouse-credentials:password)
fi
ARGS+=(--driver-memory "${DRIVER_MEMORY:-1g}")
exec /opt/spark/bin/spark-submit "${ARGS[@]}" ${SPARK_EXTRA_ARGS:-} "/opt/gdelt/jobs/$JOB" "$@"
