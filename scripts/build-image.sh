#!/usr/bin/env bash
# Build the ingestion, Spark and Grafana images and import them into every k3s node (no registry needed).
# Usage: ./scripts/build-image.sh [user@node2 user@node3 ...]   (local node always imported)
set -euo pipefail
cd "$(dirname "$0")/.."
IMAGES=(gdelt-ingest:0.2.0 gdelt-spark:0.1.0 gdelt-grafana:0.1.0)
docker build -t gdelt-ingest:0.2.0 ingestion
docker build -t gdelt-spark:0.1.0 processing
docker build -t gdelt-grafana:0.1.0 dashboard
for img in "${IMAGES[@]}"; do
  docker save "$img" | sudo k3s ctr images import -
  for h in "$@"; do
    docker save "$img" | ssh "$h" 'sudo k3s ctr images import -'
  done
done
