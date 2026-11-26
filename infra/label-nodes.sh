#!/usr/bin/env bash
# Run on the server after all nodes joined. Checks that there are >= 3 schedulable
# nodes (MinIO requires one pod per node) and labels nodes for optional pinning.
# Usage: ./infra/label-nodes.sh [serving-node-name]
set -euo pipefail
kubectl get nodes -o wide
n=$(kubectl get nodes --no-headers | grep -c ' Ready')
(( n >= 3 )) || { echo "need 3 Ready nodes, have $n"; exit 1; }
# ClickHouse (serving) goes to the node with the most RAM/disk if given.
if [[ -n "${1:-}" ]]; then kubectl label node "$1" gdelt/serving=true --overwrite; fi
