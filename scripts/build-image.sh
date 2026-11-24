#!/usr/bin/env bash
# Build the ingestion image and import it into every k3s node (no registry needed).
# Usage: ./scripts/build-image.sh [user@node2 user@node3 ...]   (local node always imported)
set -euo pipefail
cd "$(dirname "$0")/.."
IMG=gdelt-ingest:0.1.0
docker build -t "$IMG" ingestion
docker save "$IMG" | sudo k3s ctr images import -
for h in "$@"; do
  docker save "$IMG" | ssh "$h" 'sudo k3s ctr images import -'
done
