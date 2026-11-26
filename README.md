# GDELT Event Stream Analytics (Big Data Storage & Processing – Project 2)

Nền tảng streaming phân tán trên Kubernetes (k3s) để phát hiện sự kiện nổi lên trong tin tức toàn cầu từ GDELT 2.0.

`GDELT → Downloader → MinIO (raw) → Kafka → Spark/Flink Streaming → Iceberg → ClickHouse/Druid → Grafana/Superset`

- Phân chia 3 người: [docs/WORK_SPLIT.md](docs/WORK_SPLIT.md)
- Kiến trúc & quyết định: [docs/architecture.md](docs/architecture.md)
- Dựng cụm & chạy: [docs/cluster-setup.md](docs/cluster-setup.md)
- Dung lượng & thí nghiệm: [docs/capacity-and-experiments.md](docs/capacity-and-experiments.md)
- Xử lý streaming, Silver/Gold, serving, ngữ nghĩa xử lý: [docs/processing.md](docs/processing.md)

| Thư mục | Nội dung |
|---|---|
| `ingestion/` | Python: downloader (MD5, bất biến), producer replay vào Kafka, test |
| `processing/` | Spark: `stream_silver.py`, `stream_gold.py`, `batch_gold.py`, `maintenance.py`, Dockerfile, test |
| `serving/` | ClickHouse schema + views (`clickhouse/init.sql`), CLI `emerging.py` |
| `k8s/` | Manifest: MinIO, Kafka, ingestion, Postgres, ClickHouse, Spark; `jobs/` backfill/replay/batch-gold |
| `infra/` | Script cài k3s server/agent (WireGuard) |
| `scripts/` | build-image, deploy |
| `dev/` | docker-compose (Kafka, MinIO, Postgres, ClickHouse) chỉ để test cục bộ; `spark.env` |

Trạng thái: Phần 1 (hạ tầng + ingestion + raw) và Phần 2 (streaming + Silver/Gold + serving) hoàn tất ở mức code
và kiểm chứng cục bộ; chưa chạy trên cụm thật. Phần 3 (dashboard, thí nghiệm, báo cáo) chưa bắt đầu.
