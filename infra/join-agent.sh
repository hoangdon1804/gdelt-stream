#!/usr/bin/env bash
# Run on each AGENT node (2nd machine, rented VM). Needs sudo.
# Usage: SERVER_IP=<server ip> TOKEN=<node-token> ./infra/join-agent.sh            # MODE=tailscale
#        MODE=public SERVER_IP=.. NODE_IP=<this node public ip> TOKEN=.. ./infra/join-agent.sh
set -euo pipefail
: "${SERVER_IP:?}" "${TOKEN:?}"
MODE=${MODE:-tailscale}
if [[ $MODE == tailscale ]]; then
  NODE_IP=${NODE_IP:-$(tailscale ip -4 | head -1)}
  NET_ARGS=(--flannel-iface tailscale0)
else
  : "${NODE_IP:?set NODE_IP}"
  NET_ARGS=(--node-external-ip "$NODE_IP")
fi
curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable \
  K3S_URL="https://$SERVER_IP:6443" K3S_TOKEN="$TOKEN" \
  sh -s - agent --node-ip "$NODE_IP" "${NET_ARGS[@]}"
