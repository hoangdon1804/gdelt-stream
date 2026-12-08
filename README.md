# GDELT Event Stream Analytics (Big Data Storage & Processing – Project 2)

Nền tảng streaming phân tán trên Kubernetes (k3s) để phát hiện sự kiện nổi lên trong tin tức toàn cầu từ GDELT 2.0.

`GDELT → Downloader → MinIO (raw) → Kafka → Spark/Flink Streaming → Iceberg → ClickHouse/Druid → Grafana/Superset`

- **Người mới / thuyết trình, đọc trước:** [docs/presenter-guide.md](docs/presenter-guide.md)
- Phân chia 3 người: [docs/WORK_SPLIT.md](docs/WORK_SPLIT.md)
- Kiến trúc & quyết định: [docs/architecture.md](docs/architecture.md)
- Dựng cụm & chạy: [docs/cluster-setup.md](docs/cluster-setup.md)
- Dung lượng & thí nghiệm: [docs/capacity-and-experiments.md](docs/capacity-and-experiments.md)
- Xử lý streaming, Silver/Gold, serving, ngữ nghĩa xử lý: [docs/processing.md](docs/processing.md)
- **Báo cáo kỹ thuật (kết quả thí nghiệm):** [docs/report.md](docs/report.md)
- Vận hành, khởi động lại, khôi phục sau sự cố: [docs/operations.md](docs/operations.md)

| Thư mục | Nội dung |
|---|---|
| `ingestion/` | Python: downloader (MD5, bất biến), producer replay vào Kafka, test |
| `processing/` | Spark: `stream_silver.py`, `stream_gold.py`, `batch_gold.py`, `maintenance.py`, Dockerfile, test |
| `serving/` | ClickHouse schema + views (`clickhouse/init.sql`), CLI `emerging.py` |
| `dashboard/` | Grafana image: plugin ClickHouse, datasource, 2 dashboard (sinh từ `build_dashboards.py`) |
| `experiments/` | `run.py` (4 thí nghiệm hệ thống), `plot.py`, `results/` |
| `k8s/` | Manifest: MinIO, Kafka, ingestion, Postgres, ClickHouse, Spark; `jobs/` backfill/replay/batch-gold |
| `infra/` | Script cài k3s server/agent (WireGuard) |
| `scripts/` | build-image, deploy |
| `dev/` | docker-compose (Kafka, MinIO, Postgres, ClickHouse) chỉ để test cục bộ; `spark.env` |

Trạng thái: cả 3 phần hoàn tất ở mức code; đã chạy trên docker-compose (máy dev) và diễn tập trên K8s (kind 3 node).
Chưa chạy trên cụm 3 máy thật.

## Chạy nhanh trên 1 máy (dev / demo)
```bash
cd dev && docker compose up -d                 # Kafka, MinIO, Postgres, ClickHouse, Grafana
# Grafana: http://localhost:3000  (xem dashboard không cần đăng nhập; admin/admin để sửa)
../scripts/demo-live.sh                         # Spark + tải & replay ngày mới nhất
```
Chi tiết các bước: [docs/cluster-setup.md](docs/cluster-setup.md) (mục "Chạy thử cục bộ").
