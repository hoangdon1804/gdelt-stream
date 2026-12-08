# Phần 2 – Xử lý streaming, Silver/Gold, Serving

```
Kafka gdelt.events | gdelt.mentions | gdelt.gkg
  │
  ├─ spark-silver (stream_silver.py) ── 6 query ───────────────────────────────┐
  │    parse JSON → ép kiểu → kiểm tra chất lượng → dedupe (watermark 1h)       │
  │    ├─ <kind>_iceberg : Iceberg lake.silver.{events,mentions,gkg}  exactly-once
  │    └─ <kind>_ch      : ClickHouse silver_*  (at-least-once + ReplacingMergeTree)
  │                                                                            │
  ├─ spark-gold (stream_gold.py) ── 9 query = {events, terms, sources} × {15m, 1h, 24h}
  │    window(event_time) + watermark 30' → update mode → ClickHouse gold_*      │
  │                                                                            ▼
  └─ batch-gold (batch_gold.py, Job)  Iceberg silver → Iceberg gold.*_15m (chính xác)
                                       → baseline mean/std → Iceberg + ClickHouse
ClickHouse views: v_emerging_terms, v_country_bursts, v_latency_silver, v_latency_gold
CLI: serving/emerging.py      Bảo trì Iceberg: CronJob iceberg-maintenance (compaction, expire)
```

## Thành phần & lý do chọn
| Thành phần | Lựa chọn | Lý do |
|---|---|---|
| Stream engine | Spark Structured Streaming 3.5 (micro-batch) | Cùng engine cho stream + batch baseline; Iceberg sink native; `dropDuplicatesWithinWatermark` (3.5); team quen PySpark. Flink cho latency thấp hơn (event-at-a-time) nhưng thêm một hệ phải vận hành → để làm stretch goal so sánh |
| Chạy trên K8s | Driver = Deployment (client mode), executor = pod do driver tạo qua K8s API | Thuần K8s, không cần operator/helm; scale-out = đổi `EXECUTORS`; kill executor pod = fault test |
| State store | RocksDB | State cửa sổ 24h của `terms` lên tới ~5 triệu dòng/ngày → off-heap, checkpoint lên S3 |
| Table format | Iceberg 1.7 (format v2, zstd, partition `days(event_time)`) | ACID, time travel, schema evolution, sink streaming exactly-once |
| Iceberg catalog | JDBC (PostgreSQL) | Đơn giản, bền, Spark/Trino đều đọc được; không cần thêm REST service |
| Serving | ClickHouse 24.8 | OLAP cột, ingest nhanh, view có tham số; nhẹ hơn Druid (1 pod thay vì 5+ process) |
| Checkpoint | `s3a://gdelt-checkpoints/...` (MinIO EC) | Driver pod chết/chuyển node vẫn khôi phục được |

## Mô hình dữ liệu
**Silver (Iceberg `lake.silver.*`, ClickHouse `gdelt.silver_*`)**: xem DDL ở
`processing/jobs/gdelt_common.py` (`SILVER_DDL`) và `serving/clickhouse/init.sql`.
- `events`: 27 cột có kiểu (id, thời gian, actor, CAMEO code, QuadClass, Goldstein, mentions/articles, tone, ActionGeo lat/lon…)
- `mentions`: event_id, thời điểm mention, nguồn (lower-case), url, confidence, tone
- `gkg`: record_id, nguồn, `themes`/`persons`/`organizations`/`countries` dạng **mảng** (distinct), tone/polarity/word_count

Quy tắc chất lượng (bản ghi vi phạm bị loại ở Silver):
| Bảng | Quy tắc |
|---|---|
| events | `event_id`, `event_time` hợp lệ; `EventRootCode` ∈ 01..20; `QuadClass` ∈ 1..4; Goldstein ∈ [-10, 10]; lat/lon ngoài phạm vi → NULL |
| mentions | có `event_id`, `event_time`, `url` |
| gkg | có `record_id`, `event_time`; danh sách rỗng bị lọc |
| tất cả | dedupe theo khoá: events `event_id`, mentions (`event_id`,`url`), gkg `record_id` |

**Gold**
| Bảng | Khoá | Chỉ số |
|---|---|---|
| `gold_event_counts` | window, country, event_root_code, quad_class | events, mentions, articles, avg Goldstein, avg tone |
| `gold_term_counts` | window, term_type (theme/person/org), term | docs, avg tone |
| `gold_source_counts` | window, source | mentions, events (≈ distinct), avg tone |
| Iceberg `gold.*_15m` | như trên, bucket 15' | tính lại chính xác bằng batch (đối chiếu với stream) |
| `term_baseline`, `country_baseline` | window_size, key | n_buckets, mean, std |

Cửa sổ: `15m` tumbling; `1h` trượt mỗi 15'; `24h` trượt mỗi 1h; watermark mặc định 2h (Gold) / 6h (dedupe Silver), vì GDELT đôi khi công bố events/mentions trễ khoảng 1h; có thể dùng tuỳ ý `--windows 30m/5m`.
Riêng `terms` ở cửa sổ 24h chỉ giữ `theme` (`--terms-24h-types theme`, lọc trước khi aggregate): person/org có rất nhiều giá trị và mỗi bài rơi vào 24 cửa sổ chồng nhau, chiếm ~2/3 dung lượng ClickHouse và state Gold. `v_emerging_terms(ws='24h')` tính person/org 24h bằng tổng 96 cửa sổ 15m (đã kiểm tra khớp 100% với số Spark tính trước đây).
Mọi bảng gold đều có `max_ingest_ts` và `updated_at` để đo độ tươi.

## Ngữ nghĩa xử lý (processing semantics)
| Đoạn | Ngữ nghĩa | Cơ chế |
|---|---|---|
| Producer → Kafka | at-least-once theo nhóm file (không trùng do retry) | idempotent producer + checkpoint nhóm timestamp |
| Kafka → Iceberg silver | **exactly-once** | offset nằm trong checkpoint; Iceberg commit theo epoch, khi replay lại epoch thì bỏ qua commit trùng |
| Kafka → ClickHouse silver/gold | at-least-once → **idempotent** | foreachBatch có thể chạy lại một batch; ReplacingMergeTree theo khoá tự nhiên (silver) hoặc `updated_at` (gold) gộp bản trùng; truy vấn dùng `FINAL` |
| Trùng ở nguồn | loại trong watermark 6h (silver) / 2h (gold); batch dedupe toàn bộ | `dropDuplicatesWithinWatermark`, `dropDuplicates` |
| Dữ liệu trễ | event_time < watermark → bị bỏ, đếm vào `rows_dropped_by_watermark` | watermark Gold 2h; live producer chờ nhóm đủ 3 loại file tối đa 20' và vẫn gửi file về muộn (quan sát thực tế: GDELT có lúc trễ khoảng 1h) |

Event time = timestamp 15' của file GDELT (`DATEADDED` / `MentionTimeDate` / `DATE`). Processing time =
`ingest_ts` (producer) → `inserted_at` / `updated_at` (ClickHouse).

## Analytics bắt buộc → nơi trả lời
| Yêu cầu | Truy vấn |
|---|---|
| Event counts theo quốc gia/thời gian, phân bố category | `gold_event_counts` (country, event_root_code, quad_class) |
| Top themes/entities nổi lên, xu hướng chú ý của truyền thông | `gold_term_counts`, `gold_source_counts`, `v_emerging_terms` |
| Tập trung địa lý; rolling 15', 1h, 24h | `gold_event_counts` (3 window_size), `silver_events.action_lat/lon` cho bản đồ |
| Burst so với baseline lịch sử | `v_country_bursts(ws, z)` (z = (x − mean)/√(std² + 1)) |
| **Hàm bắt buộc:** chủ đề tăng mạnh nhất ở cửa sổ mới nhất so với lịch sử | `v_emerging_terms(ws, min_docs)` / `python serving/emerging.py --window 1h` |

`v_emerging_terms` lấy **cửa sổ hoàn chỉnh mới nhất** (window_end ≤ event time mới nhất + 15'), so từng term với
baseline cùng kích thước cửa sổ trong `--baseline-days` ngày trước (mặc định 28 ngày, bucket rỗng tính là 0).
Term chưa từng xuất hiện có mean = std = 0, nên điểm z của nó bằng chính số lượng → được đánh dấu là "mới".

## Kết quả kiểm chứng (cục bộ, docker, 2026-11-26)
Dữ liệu: 2 ngày thật (23–24/11/2026), 3 loại file, 1.003 triệu bản ghi Kafka.
| Kiểm tra | Kết quả |
|---|---|
| Unit test transform (`processing/run-tests.sh`) | 4/4 pass |
| Kafka events ngày 24 = Silver ClickHouse = Σ Gold 15m | 112 458 = 112 458 = 112 458 |
| Ngày 23 (có 1 nhóm bị gửi trùng do test kill producer) | Kafka 102 104 → Silver 101 301 (trùng + vi phạm quy tắc bị loại) = Σ Gold 15m |
| Iceberg silver sau khi stop/start job giữa chừng | 213 759 dòng, 213 759 khoá duy nhất → không ghi trùng |
| Rows dropped by watermark | 0 (replay đúng thứ tự) |
| Latency end-to-end (replay ×900 ≈ 5 k rec/s, **1 máy, 2 core cho 9 query**) | silver p50 ≈ 30 s, p95 ≈ 67 s; gold 15m p50 ≈ 30 s — chỉ để kiểm tra phần đo hoạt động, **phải đo lại trên cụm** |
| Emerging terms 15:30 ngày 24/11 | `TAX_FNCACT_BURGLARS` z = 33, `SOC_SUSPICIOUSACTIVITY` z = 26, "windsor castle", "norfolk police"… (khớp tin trộm ở Windsor) |

### Kiểm thử trên Kubernetes (kind 3 node, 2026-11-26)
Toàn bộ manifest được chạy trên cụm kind 1 control-plane + 2 worker (`scripts/kind-test.sh`), heap Kafka và bộ
nhớ executor được giảm do máy test có 15 GB RAM:
| Kiểm tra | Kết quả |
|---|---|
| MinIO 3 pod / 3 node, 6 ổ EC:3; Kafka 3 broker / 3 node; topic RF=3, min.isr=2 | ✔ |
| Job tạo bucket (object lock GOVERNANCE) và tạo topic | ✔ |
| Job backfill 1 ngày (288 file) → replay ×900 (530 958 bản ghi, 96 s) | ✔ |
| Spark driver (Deployment) + 2 executor pod trên 2 node khác nhau | ✔ (sau khi sửa 2 lỗi bên dưới) |
| Silver ClickHouse ngày 24/11: events / mentions / gkg | 112 458 / 301 175 / 111 522, không trùng |
| **Fault:** kill 1 executor giữa lúc shuffle của Gold | FetchFailed → Spark tính lại stage, K8s tạo executor mới; Σ Gold 15m = 112 458 (không mất, không trùng), xong sau ~40 s |
| Job `batch-gold` (k8s, 2 executor) → baseline → `v_emerging_terms` | ✔ |
| CronJob `iceberg-maintenance` | ✔ |

Lỗi chỉ lộ ra khi chạy trên K8s (đã sửa): (1) ENTRYPOINT của image chặn lệnh `executor` mà Spark dùng để
khởi động pod executor → `submit.sh` chuyển tiếp sang `/opt/entrypoint.sh`; (2) `--py-files` không chép được vào
WORKDIR chỉ-đọc → bỏ, dùng `PYTHONPATH` trong image.

## Chạy
```bash
# cụm (sau phần 1)
./scripts/build-image.sh user@node2 user@vm        # build gdelt-ingest + gdelt-spark, nạp vào các node
./scripts/deploy.sh                                 # postgres, clickhouse (+schema), spark-silver, spark-gold
kubectl -n gdelt logs -f deploy/spark-silver
kubectl -n gdelt get pods -l app=spark-executor     # executor pods
# baseline sau khi đã nạp lịch sử
kubectl apply -f k8s/jobs/batch-gold.yaml
# hỏi hàm emerging
kubectl -n gdelt port-forward svc/clickhouse 8123 &
CLICKHOUSE_PASSWORD=change-me-clickhouse python3 serving/emerging.py --window 1h --top 20

# cục bộ (docker)
cd dev && docker compose up -d && docker build -t gdelt-spark:0.1.0 ../processing
docker run -d --name gdelt-silver --network dev_default --env-file spark.env gdelt-spark:0.1.0 stream_silver.py
docker run -d --name gdelt-gold   --network dev_default --env-file spark.env gdelt-spark:0.1.0 stream_gold.py --windows 15m
```

Đổi cấu hình cho thí nghiệm (phần 3):
| Thí nghiệm | Núm điều chỉnh |
|---|---|
| Scale-out | `kubectl -n gdelt set env deploy/spark-gold EXECUTORS=4 REPORT_EXECUTORS=4` |
| Kích thước cửa sổ | args `--windows 15m` / `1h` / `24h` (mỗi lần 1 cửa sổ để so tài nguyên) |
| Throughput | `producer --rate N`; giới hạn batch: env `MAX_OFFSETS_PER_TRIGGER` |
| Trigger | `--trigger 5/10/30` |
| Fault | kill 1 executor: `kubectl -n gdelt delete pod $(kubectl -n gdelt get pod -l gdelt-job=stream_gold -o name \| head -1)`; kill driver: `kubectl -n gdelt delete pod -l app=spark-gold`; kill broker: `kubectl -n gdelt delete pod kafka-1` |
Mọi micro-batch được ghi vào `gdelt.stream_progress` (rows/s, thời gian batch, state rows, lag offset,
rows dropped, watermark, số executor) → nguồn số liệu cho báo cáo thí nghiệm.

## Vận hành
- Iceberg: CronJob `iceberg-maintenance` mỗi giờ gộp file nhỏ (streaming tạo 1 file/partition/trigger) và expire snapshot.
- Đổi schema ClickHouse: sửa `init.sql` → `./scripts/clickhouse-apply-schema.sh` (idempotent).
- Reset một query streaming: xoá prefix checkpoint tương ứng trong `gdelt-checkpoints`, khi đó query sẽ đọc lại từ `earliest`.
- Postgres catalog mất: dữ liệu và metadata vẫn còn ở MinIO, đăng ký lại bằng `CALL lake.system.register_table(...)`.
