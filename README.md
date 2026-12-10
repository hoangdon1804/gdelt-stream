# GDELT Event Stream Analytics

Đồ án môn Lưu trữ và xử lý dữ liệu lớn (Capstone Project 2, HUST): nền tảng streaming chạy trên Kubernetes,
phát hiện các sự kiện, chủ đề và quốc gia đang được tin tức toàn cầu chú ý tăng đột biến, từ dữ liệu GDELT 2.0.

```
GDELT 2.0 (15 phút/lần) ─► downloader ─► MinIO gdelt-raw (Bronze, zip gốc, object lock)
                                              │ producer (theo thứ tự thời gian)
                                              ▼
                              Kafka 3 broker: gdelt.events | gdelt.mentions | gdelt.gkg
                                              │
                   Spark Structured Streaming trên K8s (driver + executor pod, state RocksDB)
                     ├─ stream_silver ─► Iceberg lake.silver.* (MinIO + catalog Postgres) và ClickHouse silver_*
                     └─ stream_gold ───► ClickHouse gold_* (cửa sổ 15m / 1h / 24h)
                   batch_gold (Spark batch) ─► Gold 15m chính xác + baseline lịch sử ─► view phát hiện nổi lên
                                              ▼
                                   Grafana: 2 dashboard (Analytics, Pipeline)
```

- **Báo cáo kỹ thuật:** [docs/report.md](docs/report.md) (kiến trúc, mô hình dữ liệu, ngữ nghĩa xử lý, thí nghiệm E1–E4)
- **Kiến trúc và các quyết định thiết kế:** [docs/architecture.md](docs/architecture.md), [docs/processing.md](docs/processing.md)
- **Vận hành, khôi phục sau sự cố:** [docs/operations.md](docs/operations.md)
- **Phân công:** [docs/WORK_SPLIT.md](docs/WORK_SPLIT.md)

![Dashboard](docs/img/dashboard_analytics.png)

## Công nghệ

| Thành phần | Phiên bản | Vai trò |
|---|---|---|
| k3s | stable (v1.37) | Kubernetes trên 3 node |
| Apache Kafka (KRaft) | 3.9.1 | 3 broker, RF=3, `min.insync.replicas=2` |
| MinIO (phân tán) | 2025.5.24 | 3 pod × 2 ổ, EC:3; Bronze, kho Iceberg, checkpoint Spark |
| Apache Spark | 3.5.3 (PySpark) | Structured Streaming, Spark-on-K8s |
| Apache Iceberg | 1.7.1 | bảng Silver/Gold, catalog JDBC trên PostgreSQL 16.4 |
| ClickHouse | 24.8 | tầng phục vụ truy vấn cho dashboard |
| Grafana | 11.3.0 | dashboard, plugin ClickHouse 4.5.1 |
| Python | 3.12 | downloader, producer (`confluent-kafka`, `minio`) |

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| `ingestion/` | downloader (tải file GDELT, kiểm MD5, ghi một lần vào MinIO), producer (đẩy vào Kafka), test |
| `processing/` | job Spark `stream_silver.py`, `stream_gold.py`, `batch_gold.py`, `maintenance.py`; Dockerfile; test |
| `serving/` | schema và view ClickHouse (`clickhouse/init.sql`), CLI `emerging.py` |
| `dashboard/` | image Grafana; dashboard được sinh từ `build_dashboards.py` (không sửa JSON bằng tay) |
| `k8s/` | manifest: MinIO, Kafka, ingestion, Postgres, ClickHouse, Spark, Grafana; `jobs/` cho backfill và batch-gold |
| `infra/` | tạo VM trên GCP, cài k3s server/agent, gắn nhãn node |
| `scripts/` | build image, deploy, nạp lịch sử, đo độ trễ Spark, demo |
| `experiments/` | thí nghiệm E1–E4 (`run_k8s.py` trên cụm, `run.py` trên một máy), vẽ biểu đồ, kết quả thô |
| `dev/` | docker compose để chạy toàn bộ hệ thống trên một máy |

## Kết quả chính

Số đo trên cụm 3 VM e2-standard-4 (GCP), chi tiết ở [báo cáo §6](docs/report.md#6-thí-nghiệm-hệ-thống):

- Dữ liệu từ 09/10/2026 đến nay: Bronze 24 GiB zip; khoảng 28.8 triệu bản ghi Silver (6.3 M events, 16.6 M mentions,
  5.9 M GKG); ClickHouse 5.7 GiB trên đĩa (15.5 GiB chưa nén).
- Với 2 executor × 1 core, hệ thống theo kịp tải 2–4 nghìn bản ghi/s, gấp khoảng 400–750 lần tải GDELT thật
  (≈ 5.3 bản ghi/s). Độ tươi của Gold p95 khoảng 40–85 s.
- Kill driver, executor hoặc một broker Kafka giữa lúc xử lý: tự phục hồi, kết quả khớp tuyệt đối từng ngày.
- Điểm nghẽn là chi phí cố định của mỗi micro-batch (state và checkpoint đi qua MinIO), không phải CPU.

---

## 1. Chạy thử trên một máy (docker compose)

Cần Docker + Docker Compose v2, RAM ≥ 16 GB, khoảng 20 GB đĩa trống.

```bash
git clone https://github.com/hoangdon1804/gdelt-stream.git
cd gdelt-stream/dev
docker compose up -d          # lần đầu build 3 image, 5–15 phút
docker compose ps
```

Compose chạy toàn bộ hệ thống ở chế độ live: downloader tải bù 24 giờ rồi kiểm tra GDELT mỗi phút, producer đẩy
dữ liệu mới vào Kafka, Spark Silver và Gold (chỉ cửa sổ 15m) xử lý liên tục. Sau 10–20 phút dashboard có số liệu.

| Giao diện | Địa chỉ | Tài khoản |
|---|---|---|
| Grafana | http://localhost:3000 | xem không cần đăng nhập; sửa: `admin` / `admin` |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| ClickHouse HTTP | http://localhost:8123 | `default` / `changeme` |

- Demo nhanh (replay một ngày với tốc độ ×300): `./scripts/demo-live.sh` từ thư mục gốc.
- Dừng: `docker compose stop`. **Không dùng `docker compose down`**: volume ẩn danh sẽ mất hết dữ liệu.
- Mỗi container Spark bị giới hạn 2.5 GB; không chạy `batch_gold.py` hay thí nghiệm song song với Spark streaming
  trên máy 16 GB.

## 2. Dựng lại trên cụm 3 node (Kubernetes)

Phần này dựng lại đúng hệ thống đang chạy trên GCP. Với máy riêng, các bước giống nhau, chỉ khác cách tạo máy và
chế độ mạng khi cài k3s (xem [docs/cluster-setup.md](docs/cluster-setup.md)).

**Yêu cầu:** 3 node Linux (MinIO cần đúng một pod mỗi node), mỗi node ≥ 4 vCPU, 16 GB RAM, 80 GB đĩa; giờ hệ thống
được đồng bộ (đo độ trễ xuyên node).

### 2.1. Tạo 3 VM trên GCP

```bash
gcloud config set project <project-id>
gcloud config set compute/zone asia-southeast1-b
PROJECT=<project-id> ./infra/gcp-create-vms.sh   # tạo gdelt-1..3: e2-standard-4, Ubuntu 24.04, 80 GB pd-balanced
```

Mạng `default` của GCP cho phép mọi kết nối nội bộ giữa các VM, nên không cần mở thêm firewall. Không cổng nào mở ra
internet; mọi truy cập đi qua `gcloud compute ssh`.

### 2.2. Cài k3s

```bash
# trên gdelt-1 (server)
git clone https://github.com/hoangdon1804/gdelt-stream.git && cd gdelt-stream
MODE=private ./infra/install-server.sh          # in ra IP server và token

# trên gdelt-2 và gdelt-3 (agent)
git clone https://github.com/hoangdon1804/gdelt-stream.git && cd gdelt-stream
MODE=private SERVER_IP=<ip nội bộ của gdelt-1> TOKEN=<token> ./infra/join-agent.sh

# trên gdelt-1: kiểm tra đủ 3 node và chọn node chạy ClickHouse
./infra/label-nodes.sh "$(hostname -f)"
```

Script ghim `node-name` trong `/etc/rancher/k3s/config.yaml`. Thiếu bước này, sau khi VM khởi động lại k3s có thể
đăng ký node dưới tên khác, và các pod có ổ local (ClickHouse, Kafka, MinIO) bị kẹt trên node cũ.

### 2.3. Đặt mật khẩu

Repo chỉ chứa mật khẩu giả `change-me-*`. Trên gdelt-1, thay bằng mật khẩu thật (đừng commit lại):

| File | Khoá |
|---|---|
| `k8s/10-minio.yaml` | `MINIO_ROOT_PASSWORD` |
| `k8s/40-postgres.yaml` | `POSTGRES_PASSWORD` |
| `k8s/50-clickhouse.yaml` | `password` |
| `k8s/70-grafana.yaml` | `password` |

```bash
for f in minio iceberg clickhouse grafana; do
  sed -i "s/change-me-$f/$(openssl rand -hex 12)/" k8s/*.yaml
done
grep -n "PASSWORD\|password:" k8s/*.yaml      # ghi lại các mật khẩu vừa sinh
```

### 2.4. Build image

Image được build trên gdelt-1 rồi nạp thẳng vào containerd của cả 3 node, không cần registry:

```bash
# từ máy của bạn, SSH kèm chuyển tiếp key để gdelt-1 SSH tiếp được sang gdelt-2/3
gcloud compute ssh gdelt-1 --ssh-flag=-A

# trên gdelt-1
sudo apt-get install -y docker.io && sudo usermod -aG docker "$USER"   # lần đầu; đăng nhập lại sau đó
cd gdelt-stream
./scripts/build-image.sh gdelt-2 gdelt-3     # gdelt-ingest, gdelt-spark, gdelt-grafana
```

### 2.5. Triển khai

```bash
./scripts/deploy.sh
kubectl -n gdelt get pods -o wide
```

`deploy.sh` dựng MinIO, Kafka (tạo topic), downloader, Postgres, ClickHouse (áp schema), Spark Silver/Gold và
Grafana. Producer live (`gdelt-live`) để **tắt** ở lần đầu: phải nạp xong lịch sử trước, vì nếu dữ liệu hôm nay vào
Kafka trước thì watermark của Spark sẽ loại toàn bộ dữ liệu cũ đưa vào sau.

### 2.6. Nạp dữ liệu lịch sử

```bash
# 1) Tải file GDELT vào Bronze: sửa --start/--end trong k8s/jobs/backfill.yaml (--end không tính, đặt = hôm nay)
kubectl apply -f k8s/jobs/backfill.yaml
kubectl -n gdelt logs -f job/gdelt-backfill

# 2) Đẩy lịch sử vào Kafka theo từng đợt 7 ngày, chờ Spark xử lý xong mỗi đợt, rồi bật producer live
(setsid nohup ./scripts/replay-history.sh 2026-10-09 today 7 --live > ~/replay.log 2>&1 < /dev/null &)
tail -f ~/replay.log

# 3) Gold chính xác + baseline cho phát hiện nổi lên: sửa --start/--end trong k8s/jobs/batch-gold.yaml
kubectl apply -f k8s/jobs/batch-gold.yaml
kubectl -n gdelt logs -f job/batch-gold
```

`replay-history.sh` tự dừng nếu Spark bắt đầu loại dữ liệu do watermark hoặc đĩa vượt 75 %. Bị ngắt giữa chừng thì
chạy lại với `START` là ngày đầu tiên chưa nạp.

### 2.7. Kiểm tra

```bash
kubectl -n gdelt get pods                    # mọi pod Running (job: Completed)
python3 scripts/spark-lag.py                 # mỗi query Spark còn chậm bao nhiêu bản ghi so với Kafka

# Đối chiếu từng ngày: số event hợp lệ ở Silver phải bằng tổng Gold 15m
kubectl -n gdelt exec clickhouse-0 -- sh -c 'clickhouse-client --password "$CLICKHOUSE_PASSWORD" -q "
  SELECT d, s, g, s = g FROM
    (SELECT toDate(event_time) d, count() s FROM gdelt.silver_events FINAL GROUP BY d) AS a
    JOIN (SELECT toDate(window_start) d, sum(events) g FROM gdelt.gold_event_counts FINAL
          WHERE window_size = '\''15m'\'' GROUP BY d) AS b USING d
  ORDER BY d DESC LIMIT 7"'
```

Mở Grafana từ máy của bạn qua đường hầm SSH, rồi vào http://localhost:3000:

```bash
gcloud compute ssh gdelt-1 -- -N -L 3000:gdelt-1:30300
```

### 2.8. Tắt và bật cụm

```bash
PROJECT=<project-id> ./infra/gcp-create-vms.sh stop    # chỉ còn tính tiền ổ đĩa, dữ liệu giữ nguyên
PROJECT=<project-id> ./infra/gcp-create-vms.sh start   # pod chạy lại sau ~3 phút, Spark xử lý tiếp sau ~5 phút
```

Downloader tự tải bù khoảng thời gian cụm tắt (tối đa 7 ngày), producer đẩy bù theo đúng thứ tự, Spark chạy tiếp từ
checkpoint. Chi tiết và cách xử lý khi có sự cố: [docs/operations.md](docs/operations.md).

## 3. Thí nghiệm

Chạy trên gdelt-1. Script tạm dừng pipeline production trong lúc đo và tự bật lại khi xong:

```bash
(setsid nohup python3 experiments/run_k8s.py all > ~/exp.log 2>&1 < /dev/null &)   # E1–E4, khoảng 1–1.5 giờ
python3 experiments/run_k8s.py throughput --rates 1000                               # chỉ chạy một case
python3 experiments/run_k8s.py resume      # bật lại production nếu script bị kill đột ngột
```

Kết quả ở `experiments/results-k8s/`. Vẽ biểu đồ (cần `matplotlib`):
`python3 experiments/plot.py results-k8s` → `docs/img/exp_k8s_*.png`.

## 4. Test

```bash
cd ingestion && python3 -m venv .venv && .venv/bin/pip install -e '.[dev]' && .venv/bin/pytest -q
cd .. && docker build -t gdelt-spark:0.1.0 processing && processing/run-tests.sh     # test Spark, chạy trong image
```
