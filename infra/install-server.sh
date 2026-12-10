#!/usr/bin/env bash
# Install the k3s server (control plane). Run on the first node, needs sudo.
#
# Networking modes:
#   MODE=private    nodes share a private network (cloud VPC, LAN). Used on GCP: NODE_IP = internal IP.
#   MODE=tailscale  machines behind NAT (home PCs + rented VM): run k3s over the tailnet.
#   MODE=public     every node has a public IP: flannel WireGuard between public IPs.
#
# Usage:  MODE=private ./infra/install-server.sh                 # NODE_IP defaults to the first local IP
#         ./infra/install-server.sh                              # MODE=tailscale
#         MODE=public NODE_IP=<public ip> ./infra/install-server.sh
set -euo pipefail
MODE=${MODE:-tailscale}
case $MODE in
  private)   NODE_IP=${NODE_IP:-$(hostname -I | awk '{print $1}')}; NET_ARGS=() ;;
  tailscale) NODE_IP=${NODE_IP:-$(tailscale ip -4 | head -1)}; NET_ARGS=(--flannel-iface tailscale0) ;;
  public)    : "${NODE_IP:?set NODE_IP}"
             NET_ARGS=(--node-external-ip "$NODE_IP" --flannel-backend=wireguard-native --flannel-external-ip) ;;
  *) echo "MODE must be private, tailscale or public" >&2; exit 2 ;;
esac

# Pin the node name. Cloud images may set the hostname only after boot; without this k3s can come back
# under a different name after a VM restart and the pods with local volumes stay on the old node.
sudo mkdir -p /etc/rancher/k3s
[[ -e /etc/rancher/k3s/config.yaml ]] || echo "node-name: ${NODE_NAME:-$(hostname -f)}" | sudo tee /etc/rancher/k3s/config.yaml

curl -sfL https://get.k3s.io | INSTALL_K3S_CHANNEL=stable sh -s - server \
  --node-ip "$NODE_IP" --advertise-address "$NODE_IP" --tls-san "$NODE_IP" \
  "${NET_ARGS[@]}" \
  --write-kubeconfig-mode 644 \
  --disable traefik
echo "Server IP: $NODE_IP"
echo "Join token (give to the other nodes):"
sudo cat /var/lib/rancher/k3s/server/node-token
[[ $MODE == public ]] && echo "Open between nodes: 6443/tcp, 51820/udp, 10250/tcp"
echo "Latency is measured across nodes: make sure chrony/systemd-timesyncd is active everywhere."
