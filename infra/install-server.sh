#!/usr/bin/env bash
# Run on the SERVER node (your machine). Needs sudo.
# Usage: SERVER_IP=<ip reachable by all nodes> ./infra/install-server.sh
# SERVER_IP must be a routable address (public IP, LAN, or Tailscale/WireGuard IP)
# because the rented VM and the other machine will join over it.
set -euo pipefail
: "${SERVER_IP:?set SERVER_IP}"
curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable sh -s - server \
  --node-ip "$SERVER_IP" --advertise-address "$SERVER_IP" \
  --node-external-ip "$SERVER_IP" \
  --flannel-backend=wireguard-native \
  --write-kubeconfig-mode 644 \
  --disable traefik
echo "Join token (give to the other nodes):"
sudo cat /var/lib/rancher/k3s/server/node-token
echo "Open between nodes: 6443/tcp, 51820/udp (wireguard flannel), 10250/tcp"
