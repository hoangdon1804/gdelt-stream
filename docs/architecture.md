# Kiến trúc – GDELT Event Stream Analytics

**Câu hỏi nghiệp vụ:** Làm sao một nền tảng streaming phân tán phát hiện sự kiện đang nổi lên và
thay đổi đáng kể về mức độ chú ý trên tin tức toàn cầu, với độ trễ xử lý thấp và phục hồi đúng khi lỗi?

```
GDELT 2.0 (15-min files)
   │  downloader (CronJob / backfill Job, MD5 verify)
   ▼
MinIO  gdelt-raw  (BRONZE: zip gốc, object-lock, write-once)
   │  producer (replay, speedup / fixed rate)           ◄── Phần 1 (đã xong)
   ▼
Kafka (3 broker KRaft, RF=3, min.isr=2)  gdelt.events | gdelt.mentions
   │  Spark Structured Streaming / Flink                ◄── Phần 2
   ▼
Iceberg on MinIO  (SILVER cleaned  →  GOLD windowed aggregates)
   ▼
ClickHouse / Druid (serving)  ─►  Grafana / Superset    ◄── Phần 2/3
```

## Quyết định kiến trúc (và lý do)
| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| k3s đa node (WireGuard flannel) | Đề yêu cầu K8s; k3s nhẹ, chạy trên 2 máy Linux + 1 VM thuê | Control-plane 1 node (không HA); chấp nhận được cho đồ án |
| Kafka KRaft 3 broker, RF=3, `min.insync.replicas=2` | Chịu mất 1 broker mà không mất dữ liệu; bỏ ZooKeeper | Tốn RAM; ghi `acks=all` chậm hơn |
| Producer idempotent (`enable.idempotence`, `acks=all`) | Không trùng bản ghi khi retry | Throughput thấp hơn một chút |
| Key = `GLOBALEVENTID` | Cùng sự kiện → cùng partition, hỗ trợ dedupe & thứ tự | Có thể lệch partition nếu key skew (ít xảy ra) |
| Raw giữ nguyên zip + object lock | Bronze bất biến, tái xử lý được | Tốn thêm dung lượng so với chỉ giữ Parquet |
| Raw parse ở producer → JSON string | Giữ nguyên giá trị (mọi trường là string); ép kiểu ở Silver | JSON to hơn CSV; nén lz4 bù lại |
| MinIO (S3) cho object storage | Chuẩn S3, tích hợp Iceberg/Spark | Image chính thức đã ngừng ở Docker Hub → dùng mirror `bitnamilegacy/minio:2025.5.24` (pin) |
| Replay thay cho live | Tái lập được thí nghiệm, điều khiển được tốc độ | Cũng hỗ trợ live qua CronJob `gdelt-latest` |

## Mô hình dữ liệu ở Kafka (hợp đồng cho Phần 2)
Message value = JSON phẳng, mọi trường là **string hoặc null** (đúng cột GDELT 2.0, xem `schema.py`), cộng:
- `event_time` – ISO-8601 UTC, lấy từ `DATEADDED` (events) / `MentionTimeDate` (mentions) → dùng làm *event time* + watermark
- `ingest_ts` – epoch ms lúc producer gửi → đo end-to-end latency
- Key – `GLOBALEVENTID`
- Events: 61 cột; Mentions: 16 cột. Dòng sai định dạng (thiếu cột, timestamp hỏng, thiếu ID) bị loại và đếm (`bad`).

Raw layout: `s3://gdelt-raw/{export|mentions}/YYYY/MM/DD/<ts>.<kind>.CSV.zip` (metadata: `source-url`, `md5`).

Gợi ý Silver (Phần 2): `silver.events(event_id bigint, event_time timestamp, sqldate date, actor1_country, actor2_country,
event_root_code, quad_class, goldstein double, num_mentions int, num_sources int, num_articles int, avg_tone double,
action_geo_country, action_geo_lat double, action_geo_long double, source_url)` phân vùng `days(event_time)`.

## Độ phủ yêu cầu tối thiểu #1 (Phần 1)
"Automated retrieval of GDELT files and ingestion into Kafka" → `downloader` (tự động, idempotent, MD5) + `producer`.
"Immutable raw storage" → bucket object-lock (GOVERNANCE, xoá/ghi đè bị chặn — đã kiểm chứng).
