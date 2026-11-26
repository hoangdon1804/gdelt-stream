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

## Phần 2 — Streaming + Silver/Gold + Serving
- W5: làm sạch/Silver: ép kiểu, loại bản ghi lỗi, dedupe theo `GLOBALEVENTID`, bảng Iceberg `silver.events`, `silver.mentions`
  (schema ở `docs/architecture.md`)
- W6–7: Spark Structured Streaming (hoặc Flink) đọc Kafka → Iceberg; cửa sổ 15 phút / 1 giờ / 24 giờ;
  watermark; checkpoint trên MinIO; Gold aggregate tables; batch baseline lịch sử
- W8: sink vào ClickHouse/Druid; các truy vấn analytics bắt buộc (event count theo quốc gia/thời gian,
  category, top themes, burst detection so với baseline, "topic tăng mạnh nhất trong cửa sổ mới nhất")
- Đo `ingest_ts` → thời điểm có mặt ở serving để tính end-to-end latency
- Bàn giao: job streaming chạy trên K8s, bảng Gold/serving, tài liệu ngữ nghĩa xử lý (at-least-once vs exactly-once)

## Phần 3 — Dashboard, thí nghiệm, báo cáo
- W9: Grafana/Superset: live view khi replay, map theo quốc gia, burst panel
- W10: thí nghiệm throughput (tăng `--rate`), window size, scale-out (1→2→4 worker)
- W11: fault injection: kill worker/consumer/broker; đo lost/duplicate, restore checkpoint, recovery time
- W12: báo cáo kỹ thuật, slide 15–20 phút, demo tái lập, README cuối

## Quy ước làm việc
- Nhánh `main` luôn chạy được; mỗi người làm trên nhánh `p2/…`, `p3/…`, merge bằng PR.
- Hợp đồng giữa các phần: tên topic, schema JSON ở Kafka (`ingestion/src/gdelt_ingest/schema.py`), bucket `gdelt-raw`, `gdelt-warehouse`.
