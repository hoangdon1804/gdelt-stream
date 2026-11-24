#!/usr/bin/env bash
# Deploy the Person-1 stack: namespace, MinIO, Kafka (+topics), ingestion CronJob.
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/10-minio.yaml -f k8s/20-kafka.yaml
kubectl -n gdelt rollout status sts/minio --timeout=300s
kubectl -n gdelt rollout status sts/kafka --timeout=300s
kubectl apply -f k8s/30-ingestion.yaml
kubectl -n gdelt wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n gdelt get pods -o wide
