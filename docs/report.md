# Báo cáo kỹ thuật — Global News Event Stream Analytics with GDELT

*Big Data Storage and Processing — Capstone Project 2 · Nhóm 3 người · 2026*

## 1. Bài toán
**Câu hỏi nghiệp vụ:** làm sao một nền tảng streaming phân tán phát hiện được các sự kiện đang nổi lên và
những thay đổi đáng kể trong mức độ chú ý của tin tức toàn cầu, với độ trễ xử lý thấp và hành vi phục hồi đúng khi có sự cố?

**Dữ liệu:** GDELT 2.0, cứ 15 phút công bố một lần 3 loại file:
| Loại | Nội dung | Zip/ngày | Bản ghi/ngày |
|---|---|---|---|
| Events (export) | sự kiện (actor, CAMEO, địa điểm, Goldstein, tone) | ~6.4 MB | ~110 k |
| Mentions | mỗi lần một bài báo nhắc tới một sự kiện | ~8.8 MB | ~285 k |
| GKG | mỗi bài báo: themes, persons, organizations, locations, tone | ~420 MB | ~108 k |

Tốc độ thật khoảng 5.5 bản ghi/s, nên để có tải lớn hệ thống **replay** dữ liệu lịch sử với hệ số tăng tốc
(×900 nghĩa là 15 phút tin tức trong 1 giây) hoặc với tốc độ cố định (bản ghi/s). Backfill 3 tháng khoảng 39 GB zip
(~110 GB giải nén, ~43 triệu bản ghi).

## 2. Kiến trúc
```
GDELT 2.0 ──downloader (CronJob 15', backfill Job; MD5)──► MinIO gdelt-raw   BRONZE (zip gốc, object lock)
                                                             │ producer (replay theo nhóm 15', checkpoint)
                                                             ▼
                               Kafka 3 broker KRaft (RF=3, min.isr=2): gdelt.events | gdelt.mentions | gdelt.gkg
                                                             │
               ┌──────────── Spark Structured Streaming trên K8s (driver Deployment + executor pods) ────────────┐
               │ stream_silver: ép kiểu, kiểm tra chất lượng, dedupe   stream_gold: cửa sổ 15m/1h/24h, watermark     │
               └───────┬───────────────────────────────┬──────────────────────────────┬─────────────────────────┘
                       ▼                               ▼                              ▼
     Iceberg SILVER (MinIO, catalog Postgres)  ClickHouse silver_*            ClickHouse gold_*
                       │ batch_gold (Spark batch)                                    │
                       ▼                                                             ▼
     Iceberg GOLD 15m chính xác + baseline ──► ClickHouse baseline ──► views: emerging terms, bursts, latency
                                                                                     ▼
                                                                Grafana: Analytics + Pipeline dashboards
```
Triển khai: k3s trên 3 node (2 máy Linux + 1 VM thuê) nối với nhau qua Tailscale. Tất cả chạy dưới dạng pod;
tài nguyên được khai báo trong `k8s/`.

### Quyết định kiến trúc chính
| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| Kafka KRaft 3 broker, RF=3, min.isr=2, producer idempotent `acks=all` | mất 1 broker không mất dữ liệu; retry không sinh trùng | RAM; độ trễ ghi cao hơn `acks=1` |
| MinIO phân tán 3 × 2 ổ (EC:3) | object storage S3 chịu được mất 1 node | 50% dung lượng dành cho parity |
| Bronze bất biến (object lock GOVERNANCE) | tái xử lý, kiểm toán | tốn dung lượng |
| Spark Structured Streaming (micro-batch) | một engine cho cả stream và batch baseline; sink Iceberg exactly-once; `dropDuplicatesWithinWatermark` | độ trễ cỡ giây (Flink thấp hơn) |
| Iceberg + JDBC catalog (Postgres) | ACID, time travel, schema evolution, sink streaming exactly-once | phải compaction file nhỏ (CronJob) |
| ClickHouse làm serving | OLAP cột, ingest nhanh, view có tham số, 1 pod | không replicate (đủ cho đồ án) |
| Event time = timestamp 15' của GDELT; watermark 30' (gold) / 1h (dedupe) | GDELT publish đúng chu kỳ nên trễ hiếm | dữ liệu trễ hơn watermark bị loại (có đo) |
| RocksDB state store | state cửa sổ 24h × term lên tới hàng triệu dòng | I/O checkpoint |
| GKG chỉ đưa 10/27 cột vào Kafka | phân tích themes/entities cần đúng các cột đó; các cột nặng (GCAM, ảnh, XML) chiếm phần lớn dung lượng | muốn cột khác phải parse lại từ Bronze |

## 3. Mô hình dữ liệu & chất lượng
- **Bronze:** `s3://gdelt-raw/{export|mentions|gkg}/YYYY/MM/DD/<ts>.*.zip`, metadata gồm `source-url` và `md5`.
- **Kafka:** JSON phẳng giữ nguyên chuỗi gốc, thêm `event_time` (UTC) và `ingest_ts` (epoch ms lúc gửi);
  key là `GLOBALEVENTID` hoặc `GKGRECORDID`.
- **Silver** (`lake.silver.*`, partition `days(event_time)`, zstd): events 27 cột có kiểu; mentions; gkg với các trường
  `themes / persons / organizations / countries` là mảng đã distinct.
- **Gold:** `gold_event_counts` (cửa sổ × quốc gia × CAMEO root × QuadClass), `gold_term_counts`
  (cửa sổ × theme/person/org), `gold_source_counts` (cửa sổ × nguồn tin); Iceberg `gold.*_15m` (batch, chính xác);
  baseline mean/std.

Quy tắc chất lượng: số cột đúng; ID và timestamp hợp lệ; CAMEO root ∈ 01..20; QuadClass ∈ 1..4;
Goldstein ∈ [−10, 10]; lat/lon ngoài phạm vi chuyển thành NULL; dedupe theo khoá. Trên dữ liệu 23–25/11, số event
hợp lệ và duy nhất đếm thẳng từ zip Bronze **khớp tuyệt đối** với Silver và Σ Gold (101 301 / 112 458 / 116 928).

## 4. Analytics
| Yêu cầu của đề | Hiện thực |
|---|---|
| Event counts theo quốc gia/thời gian; phân bố category | `gold_event_counts`; dashboard: biểu đồ cột chồng theo QuadClass, top quốc gia, CAMEO |
| Top themes/entities nổi lên; xu hướng chú ý của truyền thông | `gold_term_counts`, `gold_source_counts`, `v_emerging_terms` |
| Tập trung địa lý; rolling 15', 1h, 24h | heatmap ActionGeo; 3 cỡ cửa sổ (15m tumbling, 1h trượt 15', 24h trượt 1h) |
| Burst so với baseline lịch sử | `v_country_bursts(ws, z)` |
| **Hàm bắt buộc:** chủ đề tăng mạnh nhất ở cửa sổ mới nhất so với lịch sử | `v_emerging_terms(ws, min_docs)`, `serving/emerging.py`, panel dashboard |

**Chỉ số emerging:** với mỗi term ở cửa sổ hoàn chỉnh mới nhất, so với baseline cùng cỡ cửa sổ trong N ngày trước đó
(bucket rỗng tính là 0): `z = (docs − mean) / √(std² + 1)`. Số +1 ở mẫu tránh trường hợp term hiếm có std ≈ 0 bị
thổi phồng. Kèm theo `ratio = (docs + 1)/(mean + 1)`. Chỉ số này minh bạch và giải thích được, không dùng ML.

Ví dụ thực tế (cửa sổ 15' lúc 23:45 ngày 25/11, baseline 2 ngày): *andy taylor* (74 bài, baseline 0.08, z = 69.7),
*duran duran* (z = 65.8), `TAX_DISEASE_PROSTATE_CANCER` (z = 46.7). Hệ thống phát hiện đúng một tin nóng về
nhạc sĩ Andy Taylor của Duran Duran và bệnh ung thư tiền liệt tuyến. Ngày 24/11, cụm `TAX_FNCACT_BURGLARS`,
*windsor castle*, *norfolk police* nổi lên ứng với vụ đột nhập ở Windsor.

## 5. Ngữ nghĩa xử lý & khả năng chịu lỗi
| Đoạn | Ngữ nghĩa | Cơ chế |
|---|---|---|
| Producer → Kafka | at-least-once theo nhóm file; không trùng do retry | idempotent producer, checkpoint `gdelt-state` |
| Kafka → Iceberg | **exactly-once** | offset nằm trong checkpoint, Iceberg commit theo epoch |
| Kafka → ClickHouse | at-least-once, nhưng **idempotent** | ReplacingMergeTree (silver: khoá tự nhiên; gold: `updated_at`) + `FINAL` |
| Trùng/trễ | trùng trong watermark bị loại; quá watermark thì bị bỏ và **đo** được | `dropDuplicatesWithinWatermark`, `rows_dropped_by_watermark` |

Sự cố đã kiểm chứng (ngoài thí nghiệm E4 bên dưới):
1. **Kill executor giữa lúc shuffle** (K8s, kind 3 node): Spark báo FetchFailed, tính lại stage, K8s tạo executor mới.
   Σ Gold vẫn bằng 112 458, xong sau khoảng 40 s.
2. **Máy dev bị treo cứng do hết RAM** (sự cố thật, ngày 26/11): sau khi khởi động lại, các job tiếp tục từ checkpoint.
   Một lần replay trùng 113 807 events cũ bị watermark loại; số liệu cuối vẫn khớp Bronze.
3. **Kill producer giữa nhóm:** resume từ checkpoint, nhóm đang dở bị gửi lại và bị loại ở bước dedupe.
4. **Mất 1 node MinIO / 1 broker Kafka:** vẫn đọc/ghi được (EC:3; RF=3/min.isr=2).

## 6. Thí nghiệm hệ thống
**Môi trường đo:** 1 laptop (16 GB RAM, docker compose), Kafka 1 broker, 1 job Spark `local[N]` bị giới hạn 2.5 GB
bằng `--memory`, trigger 5 s. Dữ liệu GDELT thật ngày 23–25/11/2026. Mỗi case dùng topic, checkpoint và database
ClickHouse `gdelt_exp` riêng (`experiments/run.py`, kết quả thô trong `experiments/results/`).
Vì chạy trên 1 máy, số tuyệt đối thấp hơn trên cụm; điều cần đọc là **xu hướng**. Trên cụm, chạy lại cùng
script với `EXECUTORS=1/2/4` (xem §8).

### E1 — Thông lượng (tốc độ đưa vào cố định trong 60 s, job Gold 3 aggregate × cửa sổ 15m, 2 core)
| Đưa vào (rec/s) | Xử lý (rec/s) | Batch TB / p95 (s) | Độ tươi Gold p50 / p95 (s) | State lớn nhất |
|---|---|---|---|---|
| 1 938 | 1 737 | 5.7 / 7.3 | 8.3 / 11.1 | 36 k |
| 4 966 | 4 283 | 5.2 / 7.6 | 6.8 / 9.5 | 61 k |
| 9 917 | 8 168 | 6.6 / 8.5 | 9.7 / 13.4 | 122 k |
| 19 865 | 14 067 | 11.1 / 14.6 | 17.3 / 26.3 | 383 k |

![throughput](img/exp_throughput.png)

*Xử lý* = tổng bản ghi / (thời điểm batch đầu → batch cuối kết thúc), tức là đã gồm phần đuôi sau khi producer dừng.
Vì vậy ở tải thấp con số này hơi thấp hơn tốc độ đưa vào. **Đến khoảng 10 k rec/s hệ thống theo kịp:** batch vẫn
quanh mức trigger 5 s và độ tươi p95 dưới 14 s. **Ở 20 k rec/s hệ thống bão hoà ở khoảng 14 k rec/s:** batch kéo dài
11 s (gấp 2 lần trigger), backlog tích lại và độ tươi p95 tăng gấp đôi lên 26 s. Đây là giới hạn của 2 core; hướng
giải quyết là thêm executor (E3) hoặc tăng trigger để giảm overhead mỗi batch.

### E2 — Kích thước cửa sổ (cùng 453 501 bản ghi events + GKG đã nạp sẵn, aggregate events + terms)
| Cửa sổ | Thời gian xử lý (s) | Batch TB (s) | State lớn nhất (dòng) | Dòng ghi ra ClickHouse (terms) |
|---|---|---|---|---|
| 15m (tumbling) | 67 | 5.4 | 161 k | 1.24 M |
| 1h (trượt 15') | 93 | 7.6 | 419 k | 3.36 M |
| 24h (trượt 1h) | 249 | 20.6 | 3.80 M | 12.3 M |

![window](img/exp_window.png)

Cửa sổ trượt nhân mỗi bản ghi lên `size/slide` lần: 1h/15' cho 4 cửa sổ, 24h/1h cho 24 cửa sổ. Cửa sổ dài còn phải
giữ state lâu hơn (size + watermark). Vì vậy so với 15m, cửa sổ 24h có **state lớn gấp 24 lần**, ghi ra nhiều gấp
10 lần và tốn thời gian gấp 3.7 lần. Đánh đổi: cửa sổ ngắn nhạy với tin mới (độ trễ thấp, nhiều nhiễu), cửa sổ dài
ổn định hơn nhưng đắt về state/IO và chậm phản ánh thay đổi. Thiết kế chọn 15m cho phát hiện nhanh, còn 1h/24h cho
xu hướng. Trong production, cửa sổ 24h nên được dẫn xuất từ bảng 15m ở tầng serving (cộng 96 bucket) thay vì giữ
state trong Spark.

### E3 — Scale-out (cùng 1 052 338 bản ghi đã nạp sẵn, 3 aggregate × 15m)
| Core Spark | Thời gian (s) | Thông lượng (rec/s) | Speedup | Batch TB (s) |
|---|---|---|---|---|
| 1 | 134 | 7 851 | 1.00 | 17.5 |
| 2 | 85 | 12 421 | 1.58 | 10.9 |
| 4 | 59 | 17 697 | 2.25 | 7.2 |

![scale](img/exp_scale.png)

Speedup dưới tuyến tính vì: (1) 3 query cùng chia sẻ driver, có phần tuần tự (lập kế hoạch micro-batch, commit
checkpoint/state lên MinIO, gửi ClickHouse); (2) state RocksDB và shuffle 12 partition; (3) laptop có 16 luồng
nhưng các container khác (Kafka, MinIO, ClickHouse) dùng chung CPU. Theo định luật Amdahl, speedup 2.25 ở 4 core
tương ứng khoảng 25% phần việc tuần tự.

### E4 — Chịu lỗi: `kill -9` driver Spark giữa lúc xử lý
| Chỉ số | Kết quả |
|---|---|
| Kill sau batch | 10 (đã xử lý 164 966 bản ghi), container down 5.3 s |
| Từ lúc restart → batch đầu tiên có dữ liệu | **16.2 s** (khởi động JVM + đọc checkpoint), batch đầu là **11** (chạy lại batch đang dở) |
| Restart → xử lý xong toàn bộ | 81 s |
| Σ events Gold 15m so với số event hợp lệ trong Bronze | 23/11: 101 301 = 101 301 · 24/11: 112 458 = 112 458 · 25/11: 116 928 = 116 928 → **chính xác** |

Ngữ nghĩa quan sát được: offset Kafka và state RocksDB được khôi phục từ checkpoint, batch đang dở được **chạy lại**
(at-least-once ở sink). Các dòng ghi lặp vào ClickHouse có cùng khoá và bị ReplacingMergeTree gộp, nên kết quả
cuối là **effectively exactly-once**: không mất, không trùng. Iceberg sink có commit theo epoch nên exactly-once thật.

## 7. Dashboard
Grafana (`http://localhost:3000` trên máy dev, NodePort 30300 trên cụm), có 2 dashboard sinh từ
`dashboard/build_dashboards.py`:
- **GDELT – Global News Analytics:** tổng quan; sự kiện theo QuadClass; top quốc gia; heatmap địa lý; bảng chủ đề
  nổi lên và burst có tô màu z; diễn biến của 6 chủ đề nổi lên nhất; phân bố CAMEO; top themes; top nguồn tin.
  Biến: cỡ cửa sổ, số bài tối thiểu, loại term.
- **GDELT – Streaming Pipeline:** rows/s, thời gian batch, Kafka lag, latency end-to-end, độ tươi Gold, state,
  rows dropped by watermark, trạng thái mới nhất của từng query.

![dashboard](img/dashboard_analytics.png)

**Demo yêu cầu** ("một sự kiện nổi lên xuất hiện trên dashboard trong lúc replay"): `scripts/demo-live.sh` tải ngày
GDELT mới nhất và replay ở ×300; dashboard tự làm mới mỗi 10 s.

## 8. Hạn chế & hướng phát triển
- Số liệu thí nghiệm lấy trên 1 máy. Cần chạy lại trên cụm 3 node với `EXECUTORS=1/2/4`, kill broker Kafka
  (`kafka-1`) và 1 node MinIO để có số liệu phân tán thật.
- ClickHouse, Postgres (catalog) và control-plane k3s mới có 1 bản sao.
- Spark micro-batch có độ trễ cỡ giây. Stretch goal: so sánh với Flink, xử lý dữ liệu trễ bằng watermark dài hơn,
  gửi cảnh báo khi có burst.
- Baseline mới tính trên 2 ngày (máy dev); trên cụm dùng 28 ngày lịch sử.

## 9. Tái lập
`docs/cluster-setup.md` (cụm, kind, compose) · `docs/processing.md` (xử lý) · `experiments/run.py` (thí nghiệm) ·
`scripts/demo-live.sh` (demo).
