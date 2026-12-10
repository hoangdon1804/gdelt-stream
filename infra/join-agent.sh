#!/usr/bin/env bash
# Join a node to the cluster as k3s agent. Run on every other node, needs sudo.
# Usage: MODE=private SERVER_IP=<server internal ip> TOKEN=<node-token> ./infra/join-agent.sh
#        SERVER_IP=<server tailscale ip> TOKEN=<node-token> ./infra/join-agent.sh       # MODE=tailscale
#        MODE=public SERVER_IP=.. NODE_IP=<this node public ip> TOKEN=.. ./infra/join-agent.sh
set -euo pipefail
: "${SERVER_IP:?}" "${TOKEN:?}"
MODE=${MODE:-tailscale}
case $MODE in
  private)   NODE_IP=${NODE_IP:-$(hostname -I | awk '{print $1}')}; NET_ARGS=() ;;
  tailscale) NODE_IP=${NODE_IP:-$(tailscale ip -4 | head -1)}; NET_ARGS=(--flannel-iface tailscale0) ;;
  public)    : "${NODE_IP:?set NODE_IP}"; NET_ARGS=(--node-external-ip "$NODE_IP") ;;
  *) echo "MODE must be private, tailscale or public" >&2; exit 2 ;;
esac

# Same reason as in install-server.sh: keep the node name stable across reboots.
sudo mkdir -p /etc/rancher/k3s
[[ -e /etc/rancher/k3s/config.yaml ]] || echo "node-name: ${NODE_NAME:-$(hostname -f)}" | sudo tee /etc/rancher/k3s/config.yaml

curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable \
  K3S_URL="https://$SERVER_IP:6443" K3S_TOKEN="$TOKEN" \
  sh -s - agent --node-ip "$NODE_IP" "${NET_ARGS[@]}"
