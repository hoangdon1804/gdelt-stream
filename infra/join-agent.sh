#!/usr/bin/env bash
# Run on each AGENT node (2nd machine, rented VM). Needs sudo.
# Usage: SERVER_IP=<server ip> NODE_IP=<this node's routable ip> TOKEN=<node-token> ./infra/join-agent.sh
set -euo pipefail
: "${SERVER_IP:?}" "${NODE_IP:?}" "${TOKEN:?}"
curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable \
  K3S_URL="https://$SERVER_IP:6443" K3S_TOKEN="$TOKEN" \
  sh -s - agent --node-ip "$NODE_IP" --node-external-ip "$NODE_IP"
