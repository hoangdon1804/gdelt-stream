#!/usr/bin/env bash
# Run on the SERVER node (your machine). Needs sudo.
#
# Networking: the two home machines are usually behind NAT, so they cannot be
# reached from the rented VM directly. Recommended: install Tailscale on all 3
# nodes (`curl -fsSL https://tailscale.com/install.sh | sh && sudo tailscale up`)
# and run k3s over the tailnet (default below, MODE=tailscale).
# If every node has a public/routable IP instead, use MODE=public (flannel
# WireGuard between public IPs).
#
# Usage:  ./infra/install-server.sh                       # MODE=tailscale, IP auto-detected
#         MODE=public NODE_IP=<public ip> ./infra/install-server.sh
set -euo pipefail
MODE=${MODE:-tailscale}
if [[ $MODE == tailscale ]]; then
  NODE_IP=${NODE_IP:-$(tailscale ip -4 | head -1)}
  NET_ARGS=(--flannel-iface tailscale0)            # vxlan inside the (already encrypted) tailnet
else
  : "${NODE_IP:?set NODE_IP}"
  NET_ARGS=(--node-external-ip "$NODE_IP" --flannel-backend=wireguard-native --flannel-external-ip)
fi
curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable sh -s - server \
  --node-ip "$NODE_IP" --advertise-address "$NODE_IP" --tls-san "$NODE_IP" \
  "${NET_ARGS[@]}" \
  --write-kubeconfig-mode 644 \
  --disable traefik
echo "Server IP: $NODE_IP"
echo "Join token (give to the other nodes):"
sudo cat /var/lib/rancher/k3s/server/node-token
[[ $MODE == public ]] && echo "Open between nodes: 6443/tcp, 51820/udp, 10250/tcp"
echo "Time sync matters for latency measurements: ensure chrony/systemd-timesyncd is active on every node."
