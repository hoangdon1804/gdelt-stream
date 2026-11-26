# Phân chia công việc (3 người, tuần tự)

Đề tài: **Project 2 – Global News Event Stream Analytics with GDELT**.
Ba phần nối tiếp nhau; mỗi người nhận "đầu ra" của người trước làm "đầu vào".

| | Người | Tuần (theo milestone chung) | Phạm vi | Bàn giao cho người sau |
|---|---|---|---|---|
| **1** | Hoàng Đôn | W1–W5 | Hạ tầng + Ingestion + Raw/Bronze | K8s cluster chạy, Kafka có topic `gdelt.events`/`gdelt.mentions`/`gdelt.gkg`, MinIO có raw layer bất biến |
| **2** | Thành viên 2 | W5–W9 | Streaming processing + Silver/Gold (Iceberg) + serving | Bảng Iceberg Silver/Gold, ClickHouse/Druid có dữ liệu near-real-time |
| **3** | Thành viên 3 | W8–W12 | Dashboard + thí nghiệm + báo cáo | Dashboard, kết quả thí nghiệm, báo cáo, slide, demo |

## Phần 1 — Hạ tầng, Ingestion, Raw storage (ĐÃ LÀM trong repo này)
- [x] W1: chọn đề, câu hỏi nghiên cứu, khảo sát GDELT 2.0 (`docs/architecture.md`)
- [x] W2: kiến trúc, mô hình dữ liệu, ước lượng dung lượng, kế hoạch thí nghiệm (`docs/architecture.md`, `docs/capacity-and-experiments.md`)
- [x] W3–4: cụm k3s đa node (máy 1 + máy 2 + VM thuê), Kafka KRaft 3 broker, MinIO
  (`infra/`, `k8s/`, `docs/cluster-setup.md`)
- [x] W3–4: downloader tự động, MD5-verify, ghi 1 lần (object lock) vào `gdelt-raw`; producer replay vào Kafka
  có điều khiển tốc độ (`ingestion/`)
- [x] Unit test + smoke test cục bộ: 288 file (1 ngày × 3 loại) → 472 k bản ghi → Kafka, idempotent, xoá raw bị chặn,
  resume từ checkpoint sau khi kill
- [x] Rà soát (v0.2): Kafka log dir nằm trong PVC, MinIO phân tán chịu lỗi 1 node, thêm GKG (bắt buộc cho
  phân tích themes), replay xen kẽ theo timestamp, live mode, kiểm tra lỗi delivery, mật khẩu trong Secret, mạng qua Tailscale
- [ ] **Việc cần làm trên máy thật (cần sudo/VM của bạn):** chạy `infra/*.sh`, `scripts/deploy.sh`,
  backfill ~1–3 tháng (xem `docs/cluster-setup.md`) — mình không có quyền cài k3s/VM từ phiên này.

## Phần 2 — Streaming + Silver/Gold + Serving (ĐÃ LÀM, chi tiết: `docs/processing.md`)
- [x] Silver: ép kiểu, quy tắc chất lượng, dedupe theo khoá trong watermark → Iceberg `lake.silver.*` (exactly-once)
  + ClickHouse `silver_*` (idempotent)
- [x] Gold streaming: events / terms (theme, person, org) / sources × cửa sổ 15m, 1h, 24h, watermark, RocksDB state,
  update mode → ClickHouse
- [x] Batch: Gold 15m chính xác trong Iceberg + baseline mean/std → burst detection, hàm "emerging topics"
- [x] Đo latency end-to-end (`ingest_ts` → `inserted_at`/`updated_at`), tiến trình từng micro-batch → `stream_progress`
- [x] Manifest K8s: Postgres (catalog), ClickHouse, Spark driver/executor, CronJob bảo trì Iceberg, Job batch-gold
- [x] Kiểm chứng cục bộ: unit test 4/4, đối chiếu Kafka = Silver = Σ Gold, Iceberg không trùng sau restart
- [x] Chạy thử toàn bộ trên K8s (kind 3 node): Spark driver/executor pod, fault test kill executor, batch-gold
- [ ] **Cần làm trên cụm thật:** backfill → replay lịch sử → `batch-gold`

**Bàn giao cho Phần 3:** bảng/view ClickHouse (`gold_*`, `v_emerging_terms`, `v_country_bursts`,
`v_latency_*`, `stream_progress`), các núm thí nghiệm (bảng cuối `docs/processing.md`).

## Phần 3 — Dashboard, thí nghiệm, báo cáo (ĐÃ LÀM)
- [x] Grafana (image `gdelt-grafana` có sẵn plugin ClickHouse + dashboard): **GDELT – Global News Analytics**
  (tổng quan, theo thời gian, heatmap địa lý, emerging terms, burst, CAMEO, themes, nguồn tin) và
  **GDELT – Streaming Pipeline** (rows/s, thời gian batch, Kafka lag, latency, state, rows dropped).
  Compose: http://localhost:3000 · K8s: `k8s/70-grafana.yaml`, NodePort 30300
- [x] Demo live: `scripts/demo-live.sh` (replay ngày mới nhất, sự kiện nổi lên xuất hiện trên dashboard)
- [x] Thí nghiệm tự động `experiments/run.py` (throughput, window, scale, fault) + biểu đồ `experiments/plot.py`
- [x] Báo cáo kỹ thuật `docs/report.md`
- [ ] Trên cụm thật: chạy lại thí nghiệm với `EXECUTORS=1/2/4`, kill broker/node; slide 15–20 phút

## Quy ước làm việc
- Nhánh `main` luôn chạy được; mỗi người làm trên nhánh `p2/…`, `p3/…`, merge bằng PR.
- Hợp đồng giữa các phần: tên topic, schema JSON ở Kafka (`ingestion/src/gdelt_ingest/schema.py`), bucket `gdelt-raw`, `gdelt-warehouse`.
