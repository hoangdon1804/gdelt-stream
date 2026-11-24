# GDELT Event Stream Analytics (Big Data Storage & Processing – Project 2)

Nền tảng streaming phân tán trên Kubernetes (k3s) để phát hiện sự kiện nổi lên trong tin tức toàn cầu từ GDELT 2.0.

`GDELT → Downloader → MinIO (raw) → Kafka → Spark/Flink Streaming → Iceberg → ClickHouse/Druid → Grafana/Superset`

- Phân chia 3 người: [docs/WORK_SPLIT.md](docs/WORK_SPLIT.md)
- Kiến trúc & quyết định: [docs/architecture.md](docs/architecture.md)
- Dựng cụm & chạy: [docs/cluster-setup.md](docs/cluster-setup.md)
- Dung lượng & thí nghiệm: [docs/capacity-and-experiments.md](docs/capacity-and-experiments.md)

| Thư mục | Nội dung |
|---|---|
| `ingestion/` | Python: downloader (MD5, bất biến), producer replay vào Kafka, test |
| `k8s/` | Manifest: MinIO, Kafka KRaft 3 broker, CronJob ingestion, jobs backfill/replay |
| `infra/` | Script cài k3s server/agent (WireGuard) |
| `scripts/` | build-image, deploy |
| `dev/` | docker-compose chỉ để smoke test cục bộ |

Trạng thái: Phần 1 (hạ tầng + ingestion + raw) hoàn tất ở mức code & smoke test; Phần 2, 3 chưa bắt đầu.
