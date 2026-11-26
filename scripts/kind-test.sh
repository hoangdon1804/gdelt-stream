#!/usr/bin/env bash
# Rehearse the full deployment on a local 3-node kind cluster (needs docker, kind, kubectl).
# Uses ~6-8 GB RAM; resources are reduced for the test (Kafka heap, Spark executors).
# Usage: ./scripts/kind-test.sh up      # cluster + Part 1 + Part 2, backfill + replay 1 day
#        ./scripts/kind-test.sh down
set -euo pipefail
cd "$(dirname "$0")/.."
DAY=${DAY:-2026-11-24}; NEXT=$(date -d "$DAY + 1 day" +%F)
if [[ ${1:-up} == down ]]; then kind delete cluster --name gdelt; exit; fi
cat <<YAML | kind create cluster --name gdelt --wait 120s --config -
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes: [{role: control-plane}, {role: worker}, {role: worker}]
YAML
kubectl taint nodes gdelt-control-plane node-role.kubernetes.io/control-plane:NoSchedule- || true
docker build -t gdelt-ingest:0.2.0 ingestion && docker build -t gdelt-spark:0.1.0 processing
docker build -t gdelt-grafana:0.1.0 dashboard
kind load docker-image --name gdelt gdelt-ingest:0.2.0 gdelt-spark:0.1.0 gdelt-grafana:0.1.0
./scripts/deploy.sh all
kubectl -n gdelt set env sts/kafka KAFKA_HEAP_OPTS="-Xms384m -Xmx384m"   # test-only: smaller heap
kubectl -n gdelt scale deploy/spark-gold --replicas=0
kubectl -n gdelt set env deploy/spark-silver EXECUTOR_MEMORY=512m DRIVER_MEMORY=768m
sed "s/\"2026-09-01\", \"--end\", \"2026-11-24\"/\"$DAY\", \"--end\", \"$NEXT\"/" k8s/jobs/backfill.yaml | kubectl apply -f -
kubectl -n gdelt wait --for=condition=complete job/gdelt-backfill --timeout=900s
sed "s/\"2026-11-20\", \"--end\", \"2026-11-24\"/\"$DAY\", \"--end\", \"$NEXT\"/" k8s/jobs/replay.yaml | kubectl apply -f -
echo "replaying $DAY; watch: kubectl -n gdelt logs -f deploy/spark-silver"
