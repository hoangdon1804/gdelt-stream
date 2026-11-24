# Dựng cụm (3 node: máy của bạn, máy thứ hai, VM thuê)

Yêu cầu: 3 máy Linux liên lạc được với nhau (IP công khai, LAN, hoặc Tailscale/WireGuard).
Mở: `6443/tcp`, `51820/udp`, `10250/tcp`. Gợi ý: ≥ 4 GB RAM/node, ≥ 100 GB đĩa ở node lưu MinIO.

```bash
# 1) Máy của bạn (server). SERVER_IP phải truy cập được từ 2 node kia
SERVER_IP=<ip> ./infra/install-server.sh          # in ra token

# 2) Máy thứ hai và VM thuê (agent)
SERVER_IP=<ip server> NODE_IP=<ip node này> TOKEN=<token> ./infra/join-agent.sh

# 3) Trên server
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
kubectl get nodes
./infra/label-nodes.sh <tên node nhiều đĩa nhất>   # gắn gdelt/storage=true cho MinIO

# 4) Build image và nạp vào các node (ssh không mật khẩu tới node khác)
./scripts/build-image.sh user@node2 user@vm

# 5) Triển khai
./scripts/deploy.sh

# 6) Backfill lịch sử + replay
kubectl apply -f k8s/jobs/backfill.yaml && kubectl -n gdelt logs -f job/gdelt-backfill
kubectl apply -f k8s/jobs/replay.yaml   && kubectl -n gdelt logs -f job/gdelt-replay
```
Console MinIO: `http://<node>:30901`. Đổi mật khẩu mặc định `change-me-minio` trong
`k8s/10-minio.yaml` và `k8s/30-ingestion.yaml` trước khi để lộ ra internet.

## Chạy thử cục bộ (không phải bản nộp)
```bash
cd dev && docker compose up -d
docker exec dev-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic gdelt.events --partitions 3
cd ../ingestion && pip install -e '.[dev]' && pytest
python -m gdelt_ingest.downloader backfill --start 2026-11-22 --end 2026-11-23 --kinds export
python -m gdelt_ingest.producer --start 2026-11-22 --end 2026-11-23 --speedup 0
```
