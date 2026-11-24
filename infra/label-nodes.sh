#!/usr/bin/env bash
# Run on the server after all nodes joined. Pin MinIO to the node with the most disk.
# Usage: ./infra/label-nodes.sh <storage-node-name>
set -euo pipefail
kubectl get nodes -o wide
kubectl label node "${1:?storage node name}" gdelt/storage=true --overwrite
