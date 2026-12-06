#!/usr/bin/env bash
# Deploy the whole platform (idempotent).
#   Part 1: namespace, MinIO, Kafka (+topics), ingestion
#   Part 2: Postgres (Iceberg catalog), ClickHouse (serving), Spark streaming apps
#   Part 3: Grafana dashboards (NodePort 30300)
# Usage: ./scripts/deploy.sh [part1|all]   (default: all)
set -euo pipefail
cd "$(dirname "$0")/.."
WHAT=${1:-all}
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/10-minio.yaml -f k8s/20-kafka.yaml
kubectl -n gdelt rollout status sts/minio --timeout=300s
kubectl -n gdelt rollout status sts/kafka --timeout=300s
kubectl -n gdelt wait --for=condition=complete job/minio-buckets job/kafka-topics --timeout=300s
# gdelt-live ships with replicas: 0 (history must be replayed first); keep whatever it is scaled to now so a
# re-deploy does not stop a running live producer.
LIVE=$(kubectl -n gdelt get deploy gdelt-live -o jsonpath='{.spec.replicas}' 2>/dev/null || true)
sed "/name: gdelt-live/,/^  replicas:/ s/^  replicas: 0/  replicas: ${LIVE:-0}/" k8s/30-ingestion.yaml | kubectl apply -f -
if [[ $WHAT == all ]]; then
  kubectl -n gdelt create configmap clickhouse-init \
    --from-file=init.sql=serving/clickhouse/init.sql --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -f k8s/40-postgres.yaml -f k8s/50-clickhouse.yaml
  kubectl -n gdelt rollout status sts/postgres --timeout=300s
  kubectl -n gdelt rollout status sts/clickhouse --timeout=300s
  # init.sql only runs on an empty data dir; re-apply so schema changes land too
  # (all statements are IF NOT EXISTS / CREATE OR REPLACE).
  ./scripts/clickhouse-apply-schema.sh
  kubectl apply -f k8s/60-spark.yaml -f k8s/70-grafana.yaml
fi
kubectl -n gdelt get pods -o wide
[[ ${LIVE:-0} == 0 ]] && echo "gdelt-live is off: run backfill + replay (+ batch-gold) first, then" \
  "kubectl -n gdelt scale deploy/gdelt-live --replicas=1   (docs/cluster-setup.md, steps 6-8)"
exit 0
