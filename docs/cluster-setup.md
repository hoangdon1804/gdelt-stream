# Dựng cụm 3 node

Hướng dẫn đầy đủ, từng bước, cho cụm đang chạy trên GCP nằm ở [README](../README.md#2-dựng-lại-trên-cụm-3-node-kubernetes).
Trang này ghi các lựa chọn khác (máy cá nhân, mạng) và chi tiết từng bước.

Yêu cầu: 3 node Linux (MinIO cần đúng 1 pod/node nên **bắt buộc ≥ 3 node**). Gợi ý mỗi node:
≥ 4 vCPU, ≥ 8 GB RAM, ≥ 120 GB đĩa trống (2 × 50 Gi MinIO + 20 Gi Kafka; node serving thêm 30 Gi ClickHouse).
Tổng yêu cầu (request) cả hệ ≈ 6 vCPU, ~14 GB RAM khi chạy 2 app Spark × 2 executor. Đồng bộ giờ (chrony) cho
mọi node vì latency được đo xuyên node. Cụm nộp bài: 3 VM GCP e2-standard-4 (4 vCPU, 16 GB RAM, 80 GB đĩa).

Mạng, chọn qua biến `MODE` của `infra/install-server.sh` và `infra/join-agent.sh`:
- `MODE=private`: các node chung một mạng riêng (VPC của cloud, LAN). Đây là cách dựng cụm trên GCP.
- `MODE=tailscale` (mặc định): máy ở nhà nằm sau NAT, nối qua Tailscale
  (`curl -fsSL https://tailscale.com/install.sh | sh && sudo tailscale up`).
- `MODE=public`: cả 3 node có IP public (mở `6443/tcp`, `51820/udp`, `10250/tcp`).

```bash
# 1) Node server
MODE=private ./infra/install-server.sh            # in ra IP server + token

# 2) Hai node còn lại (agent)
MODE=private SERVER_IP=<ip của server> TOKEN=<token> ./infra/join-agent.sh

# 3) Trên server
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
./infra/label-nodes.sh <node nhiều RAM nhất>       # kiểm tra đủ 3 node, gắn gdelt/serving=true

# 4) Build image và nạp vào các node (ssh không mật khẩu tới node khác)
./scripts/build-image.sh user@node2 user@vm

# 5) Triển khai (đổi các mật khẩu change-me-* trong Secret trước, xem bên dưới)
./scripts/deploy.sh          # gdelt-live (producer live) để TẮT ở lần đầu; downloader chạy ngay

# 6) Backfill lịch sử + replay. Sửa --start/--end trong 2 file trước (--end loại trừ, đặt = hôm nay).
#    Replay theo đợt 7–14 ngày, --speedup 0: Kafka mỗi broker 20 Gi, giữ 7 ngày.
kubectl apply -f k8s/jobs/backfill.yaml && kubectl -n gdelt logs -f job/gdelt-backfill
# Cách đã dùng trên cụm GCP: scripts/replay-history.sh tự chia đợt 7 ngày, chờ Spark xử lý xong từng đợt,
# dừng khi có dữ liệu bị watermark loại hoặc đĩa > 75 %, và bật producer live ở cuối (gộp bước 6 và 8):
#   ./scripts/replay-history.sh 2026-10-09 today 7 --live
# Hoặc làm tay từng đợt bằng Job replay:
kubectl apply -f k8s/jobs/replay.yaml   && kubectl -n gdelt logs -f job/gdelt-replay
kubectl -n gdelt exec kafka-0 -- df -h /var/lib/kafka/data   # kiểm tra đĩa giữa các đợt
# đợt sau: kubectl -n gdelt delete job gdelt-replay, sửa ngày, apply lại

# 7) spark-silver, spark-gold đã được deploy.sh bật; sau khi replay xong (sửa --start/--end cho khớp):
kubectl apply -f k8s/jobs/batch-gold.yaml && kubectl -n gdelt logs -f job/batch-gold   # gold chính xác + baseline

# 8) Bật chế độ live: producer đẩy file mới từ Bronze vào Kafka, bắt đầu từ hôm nay
kubectl -n gdelt scale deploy/gdelt-live --replicas=1
```
**Trên VM cloud (GCP), ghim tên node trước khi cài k3s:**
`echo "node-name: $(hostname -f)" | sudo tee /etc/rancher/k3s/config.yaml` (tạo thư mục trước nếu chưa có).
Ảnh Ubuntu của GCP không có `/etc/hostname`; khi VM khởi động lại, k3s có thể chạy trước lúc máy nhận tên đầy
đủ và đăng ký một node mới tên ngắn. Node cũ thành NotReady, các pod có ổ local-path (ClickHouse, Kafka, MinIO)
kẹt ở Terminating. Đã xảy ra khi thử tắt/bật cụm ngày 08/12/2026.

**Thứ tự 5 → 6 → 7 → 8 là bắt buộc.** Spark trên K8s đọc Kafka từ `earliest`. Nếu dữ liệu live (hôm nay) vào
topic trước dữ liệu lịch sử, watermark (Silver 6 h, Gold 2 h) đã ở hiện tại và loại toàn bộ lịch sử replay sau
đó (`rows_dropped_by_watermark` > 0 trong `gdelt.stream_progress`). Vì vậy `gdelt-live` mặc định `replicas: 0`;
chạy lại `deploy.sh` sau này giữ nguyên số replica đang có, không tắt live. Lỡ sai thứ tự: xem quy trình khôi phục
trong `docs/operations.md` (thế hệ checkpoint mới = đổi `CHECKPOINT_ROOT` trong ConfigMap `spark-env`).

`gdelt-downloader` là Deployment: lúc khởi động tải bù từ file mới nhất trong Bronze (24 h – 7 ngày), sau đó
kiểm tra GDELT mỗi phút và quét lại 6 h gần nhất để vá file GDELT công bố muộn (404 khoảng 1 h là bình thường).
Console MinIO: `http://<node>:30901`. Đổi mật khẩu mặc định `change-me-minio` trong Secret
`minio-credentials` (`k8s/10-minio.yaml`; các workload khác đọc từ Secret này) trước khi để lộ ra internet.

## Diễn tập trên kind (3 node giả lập, ~6–8 GB RAM)
```bash
./scripts/kind-test.sh up     # dựng cụm, deploy phần 1 + 2, backfill + replay 1 ngày
./scripts/kind-test.sh down
```

## Chạy thử cục bộ (không phải bản nộp)
**Một lệnh:** `cd dev && docker compose up -d` chạy toàn bộ: Kafka, MinIO, Postgres, ClickHouse, Grafana,
Spark silver + gold, và **chế độ live**:
- `downloader`: tải bù 24 h, sau đó **mỗi phút** kiểm tra GDELT, đồng thời quét lại 6 h gần nhất để vá các file
  GDELT công bố muộn (có lúc trễ khoảng 1 h).
- `producer-live`: kiểm tra mỗi 30 s; đẩy nhóm 15' mới vào Kafka khi đủ 3 loại file, hoặc sau tối đa 20' thì đẩy
  phần đã có, phần còn thiếu được gửi bổ sung khi về (watermark Spark 2h/6h vẫn nhận). Grafana: http://localhost:3000 (giờ Việt Nam;
xem không cần đăng nhập, `admin` / `admin` để sửa). Demo replay nhanh 1 ngày: `../scripts/demo-live.sh`.
Xem log: `docker compose logs -f producer-live spark-silver`. Dừng: `docker compose stop`.
Thí nghiệm (dừng Spark của compose trước để đủ RAM: `docker compose stop spark-silver spark-gold`):
`ingestion/.venv/bin/python experiments/run.py all`.

Máy 16 GB: chạy Spark với `--memory 2500m` (ví dụ `docker run -d --memory 2500m --name gdelt-silver ...`) và
`stream_gold.py --windows 15m`; không chạy `batch_gold.py` song song với 2 job streaming. Thiếu giới hạn này,
máy có thể treo cứng thay vì chỉ container bị kill (đã xảy ra khi test).

```bash
cd dev && docker compose up -d
for t in gdelt.events gdelt.mentions gdelt.gkg; do
  docker exec dev-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $t --partitions 6
done
cd ../ingestion && pip install -e '.[dev]' && pytest
python -m gdelt_ingest.downloader backfill --start 2026-11-23 --end 2026-11-24
python -m gdelt_ingest.producer --start 2026-11-23 --end 2026-11-24 --speedup 0
```
