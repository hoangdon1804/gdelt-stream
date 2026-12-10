# Kiến trúc – GDELT Event Stream Analytics

**Câu hỏi nghiệp vụ:** Làm sao một nền tảng streaming phân tán phát hiện sự kiện đang nổi lên và
thay đổi đáng kể về mức độ chú ý trên tin tức toàn cầu, với độ trễ xử lý thấp và phục hồi đúng khi lỗi?

```
GDELT 2.0 (15-min files)
   │  downloader (Deployment, kiểm tra mỗi phút / backfill Job, MD5 verify)   events · mentions · GKG
   ▼
MinIO 3 node × 2 ổ, EC:3   gdelt-raw (BRONZE: zip gốc, object-lock, write-once)
   │  producer (replay theo nhóm timestamp: speedup / rate / follow live, checkpoint)
   ▼                                                    ◄── Phần 1 (đã xong)
Kafka (3 broker KRaft, RF=3, min.isr=2)  gdelt.events | gdelt.mentions | gdelt.gkg
   │  Spark Structured Streaming on K8s (driver Deployment + executor pods, RocksDB state)
   ├──► Iceberg on MinIO (JDBC catalog: Postgres)   SILVER exactly-once     ◄── Phần 2 (đã xong)
   │        └─ batch_gold: GOLD 15m chính xác + baseline lịch sử
   └──► ClickHouse (serving): silver_*, gold_* (15m / 1h / 24h), baseline, views
            ▼
        Grafana dashboard, thí nghiệm, báo cáo   ◄── Phần 3
```

## Quyết định kiến trúc (và lý do)
| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| k3s 3 node trên 3 VM GCP (mạng VPC nội bộ); script cũng hỗ trợ Tailscale/WireGuard cho máy cá nhân sau NAT | Đề yêu cầu K8s; k3s nhẹ; 3 VM cùng cấu hình cho số đo ổn định | Control-plane, ClickHouse và Postgres mỗi thứ 1 bản (không HA); chấp nhận được cho đồ án |
| Kafka KRaft 3 broker, RF=3, `min.insync.replicas=2` | Chịu mất 1 broker mà không mất dữ liệu; bỏ ZooKeeper | Tốn RAM; ghi `acks=all` chậm hơn |
| Producer idempotent (`enable.idempotence`, `acks=all`) | Không trùng bản ghi khi retry | Throughput thấp hơn một chút |
| Key = `GLOBALEVENTID` (events, mentions), `GKGRECORDID` (gkg) | Cùng sự kiện → cùng partition, hỗ trợ dedupe & thứ tự | Có thể lệch partition nếu key skew (ít xảy ra) |
| Raw giữ nguyên zip + object lock | Bronze bất biến, tái xử lý được | Tốn thêm dung lượng so với chỉ giữ Parquet |
| Raw parse ở producer → JSON string | Giữ nguyên giá trị (mọi trường là string); ép kiểu ở Silver | JSON to hơn CSV; nén lz4 bù lại |
| MinIO phân tán 3 pod × 2 ổ (erasure coding EC:3), 1 pod/node | Chuẩn S3 cho Iceberg/Spark; mất 1 node vẫn đọc + ghi được (đã thử) | Hiệu dụng 50% dung lượng; image chính thức đã ngừng ở Docker Hub → mirror `bitnamilegacy/minio:2025.5.24` (pin) |
| Thêm GKG (chỉ giữ 10 cột) | Analytics "top emerging themes/entities" cần V1Themes/Persons/Organizations, mà bảng Events không có; GKG là nguồn dữ liệu lớn nhất (~420 MB zip/ngày) | Bỏ các cột nặng (GCAM, ảnh, XML) ở Kafka, nhưng zip gốc vẫn còn ở Bronze |
| Replay theo nhóm timestamp | Events, mentions, GKG của cùng 15 phút đến cùng lúc → cửa sổ event-time đúng | — |
| Checkpoint producer (`gdelt-state`) + chế độ `--follow` | Live mode: Deployment `gdelt-downloader` tải file mới mỗi phút → Deployment `gdelt-live` đẩy vào Kafka (bật sau khi replay lịch sử); restart tiếp tục từ nhóm cuối | At-least-once theo file; downstream dedupe theo key |
| Spark Structured Streaming + Iceberg + ClickHouse | Chi tiết và lý do ở `docs/processing.md` | Độ trễ micro-batch (vài chục giây trên cụm) cao hơn Flink |
| Replay lịch sử rồi chạy live | Replay tái lập được thí nghiệm và điều khiển được tốc độ; live đưa dữ liệu mới lên dashboard | Phải replay xong lịch sử trước khi bật live (watermark) |

## Mô hình dữ liệu ở Kafka (hợp đồng cho Phần 2)
Message value = JSON phẳng, mọi trường là **string hoặc null** (đúng cột GDELT 2.0, xem `schema.py`), cộng:
- `event_time` – ISO-8601 UTC, lấy từ `DATEADDED` (events) / `MentionTimeDate` (mentions) → dùng làm *event time* + watermark
- `ingest_ts` – epoch ms lúc producer gửi → đo end-to-end latency
- Key – `GLOBALEVENTID`
- Events: 61 cột; Mentions: 16 cột; GKG: 10/27 cột (`GKGRECORDID, DATE, SourceCollectionIdentifier,
  SourceCommonName, DocumentIdentifier, Themes, Locations, Persons, Organizations, Tone`, dạng V1).
- Dòng sai định dạng (sai số cột, timestamp hỏng, thiếu ID) bị loại và đếm (`bad`).

Raw layout: `s3://gdelt-raw/{export|mentions|gkg}/YYYY/MM/DD/<ts>.<kind>.CSV.zip` (metadata: `source-url`, `md5`).

Silver/Gold: xem `docs/processing.md`.

## Độ phủ yêu cầu tối thiểu #1 (Phần 1)
"Automated retrieval of GDELT files and ingestion into Kafka" → `downloader` (tự động, idempotent, MD5) + `producer`.
"Immutable raw storage" → bucket object-lock (GOVERNANCE, xoá/ghi đè bị chặn — đã kiểm chứng).
