# Báo cáo kỹ thuật — Global News Event Stream Analytics with GDELT

*Big Data Storage and Processing — Capstone Project 2 · Nhóm 3 người · 2026*

**Mã nguồn:** https://github.com/hoangdon1804/gdelt-stream (hướng dẫn tái dựng hệ thống trong `README.md`)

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

**Dữ liệu trên cụm nộp bài** (đo ngày 10/12/2026, từ 09/10/2026): Bronze 24 GiB zip (5 979 nhóm 15 phút);
Silver khoảng 28.8 triệu bản ghi (6.3 M events, 16.6 M mentions, 5.9 M GKG); Iceberg 2.0 GiB;
ClickHouse 5.7 GiB trên đĩa (15.5 GiB chưa nén).

## 2. Kiến trúc
```
GDELT 2.0 ──downloader (mỗi phút, backfill Job; MD5)───► MinIO gdelt-raw   BRONZE (zip gốc, object lock)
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
Triển khai: k3s trên 3 VM Google Cloud e2-standard-4 (4 vCPU, 16 GB RAM) trong cùng một mạng VPC. Tất cả chạy
dưới dạng pod; tài nguyên được khai báo trong `k8s/`.

### Quyết định kiến trúc chính
| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| Kafka KRaft 3 broker, RF=3, min.isr=2, producer idempotent `acks=all` | mất 1 broker không mất dữ liệu; retry không sinh trùng | RAM; độ trễ ghi cao hơn `acks=1` |
| MinIO phân tán 3 × 2 ổ (EC:3) | object storage S3 chịu được mất 1 node | 50% dung lượng dành cho parity |
| Bronze bất biến (object lock GOVERNANCE) | tái xử lý, kiểm toán | tốn dung lượng |
| Spark Structured Streaming (micro-batch) | một engine cho cả stream và batch baseline; sink Iceberg exactly-once; `dropDuplicatesWithinWatermark` | độ trễ vài chục giây trên cụm (Flink thấp hơn) |
| Iceberg + JDBC catalog (Postgres) | ACID, time travel, schema evolution, sink streaming exactly-once | phải compaction file nhỏ (CronJob) |
| ClickHouse làm serving | OLAP cột, ingest nhanh, view có tham số, 1 pod | không replicate (đủ cho đồ án) |
| Event time = timestamp 15' của GDELT; watermark 2 h (Gold) / 6 h (dedupe ở Silver) | GDELT đôi khi công bố file trễ khoảng 1 h | state giữ lâu hơn; dữ liệu trễ hơn watermark bị loại (có đo) |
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
**Môi trường đo (cụm thật, 08/12/2026):** 3 VM GCP e2-standard-4 (4 vCPU, 16 GB RAM, đĩa pd-balanced) chạy k3s.
Tổng 12 vCPU dùng chung với Kafka (3 broker), MinIO (3 pod, EC:3), ClickHouse và Postgres. Spark 3.5 chạy trên
K8s: driver là một pod, mỗi executor là một pod 1 core, 2 GB heap + 1.5 GB overhead (E2 dùng 3 GB + 3 GB như
`spark-gold`). State RocksDB, checkpoint trên MinIO (S3A), trigger 10 s, watermark 2 h, giống production. Mỗi case
có topic riêng (6 partition, RF=3), checkpoint riêng và database ClickHouse `gdelt_exp`; pipeline production được
tạm dừng trong lúc đo rồi tự chạy tiếp. Dữ liệu GDELT thật tháng 11/2026. Script `experiments/run_k8s.py`, kết
quả thô `experiments/results-k8s/`, ảnh chụp trong lúc chạy `docs/img/exp-k8s/`. E1 và E2 được chạy 2 lần; bảng
dùng lần 2, lần 1 lưu ở `experiments/results-k8s-run1/`. E3 và E4 chạy 1 lần.

**Tải thật để đối chiếu:** 7 ngày trước 08/12, cụm nhận trung bình 455 k bản ghi/ngày (99 k events, 262 k
mentions, 94 k GKG), tức khoảng **5.3 rec/s**. Đợt 15 phút lớn nhất có **10 217 bản ghi**.

### E1 — Thông lượng (đưa vào tốc độ cố định trong 90 s; job Gold 3 aggregate × cửa sổ 15m; 2 executor × 1 core)
| Đưa vào (rec/s) | Xử lý (rec/s) | Batch TB / p95 (s) | Độ tươi Gold p50 / p95 (s) | Kafka lag lớn nhất / lúc ngừng đưa vào | State lớn nhất |
|---|---|---|---|---|---|
| 1 006 | 700 | 20.4 / 29.7 | 31.7 / 46.6 | 34 k / 31 k | 93 k |
| 1 995 | 1 470 | 19.8 / 27.5 | 30.5 / 40.1 | 71 k / 54 k | 135 k |
| 3 839 | 2 737 | 25.6 / 41.5 | 49.0 / 66.9 | 185 k / 185 k | 272 k |
| 8 025 | 4 851 | 29.5 / 48.2 | 64.3 / 84.9 | 423 k / 414 k | 569 k |

![throughput k8s](img/exp_k8s_throughput.png)

*Xử lý* = tổng bản ghi / (lúc batch đầu bắt đầu → lúc batch cuối commit), đã gồm khởi động và phần đuôi sau khi
producer dừng, nên luôn thấp hơn tốc độ đưa vào. Chỉ số cho biết hệ thống có theo kịp hay không là **Kafka lag**:
- **Đến khoảng 2 k rec/s hệ thống theo kịp.** Lag chỉ tăng tới khoảng tốc độ × thời gian một batch (≈ 30 s dữ liệu)
  rồi đứng yên. Độ tươi p95 là 40–47 s.
- **Từ 4 k rec/s hệ thống bão hoà.** Lag tăng liên tục cho tới khi ngừng đưa vào. Khi quá tải, batch lớn hơn nên
  hệ thống vẫn xử lý được khoảng 4.9 k rec/s, nhưng độ tươi p95 tăng lên 67–85 s.

Với 2 core, sức chứa bền vững nằm giữa 2 k và 4 k rec/s, tức **gấp khoảng 400–750 lần tải GDELT trung bình**. Đợt
15 phút lớn nhất (10 k bản ghi) được xử lý trong 1–2 batch, dưới 1 phút. Thời gian một batch gần như không đổi
(20–30 s) dù tải tăng 8 lần, và đó chính là điểm nghẽn (§6.5). Executor dùng trung bình 1.5–2.2 core, tức gần hết
phần được cấp. Chạy lần 1 cho 704 / 1 394 / 2 543 / 5 486 rec/s, sai lệch giữa hai lần không quá 13 %.

![E1 lúc đưa vào 8 000 rec/s](img/exp-k8s/e1_throughput_8000rps.png)

### E2 — Kích thước cửa sổ (cùng 223 980 bản ghi events + GKG ngày 24/11 nạp sẵn; aggregate events + terms; tối đa 20 000 bản ghi/batch)
| Cửa sổ | Thời gian xử lý (s) | Batch TB (s) | State lớn nhất (dòng) | Dòng terms ghi ra ClickHouse | RAM executor đỉnh |
|---|---|---|---|---|---|
| 15m (tumbling) | 146 | 24.0 | 211 k | 617 k | 2.6 GB |
| 1h (trượt 15') | 184 | 30.3 | 535 k | 1.67 M | 2.5 GB |
| 24h (trượt 1h), mọi loại term | 280 | 46.2 | 3.72 M | 6.12 M | 3.3 GB |
| 24h (trượt 1h), **chỉ theme** (cấu hình production) | 164 | 25.9 | 266 k | 503 k | 2.8 GB |

![window k8s](img/exp_k8s_window.png)

Giống trên laptop: cửa sổ trượt nhân mỗi bản ghi lên `size/slide` lần (1h/15' là 4 cửa sổ, 24h/1h là 24 cửa sổ),
và cửa sổ dài phải giữ state lâu hơn. Cửa sổ 24h đủ mọi loại term có **state lớn gấp 17.6 lần** và ghi ra nhiều
gấp 9.9 lần so với 15m.

E2 cũng là phép đo cho quyết định đưa vào production ngày 08/12: cửa sổ 24h của `terms` **chỉ giữ theme**, còn
person/org 24h được view `v_emerging_terms` cộng từ 96 cửa sổ 15m trong ClickHouse (đã kiểm tra khớp 100 %). So với
24h đủ mọi loại term, cách này cho **state nhỏ hơn 14 lần**, **ghi ra ClickHouse ít hơn 12 lần**, và tiết kiệm
0.6 GB RAM mỗi executor. Thời gian xử lý giảm 41 % ở lần 2 nhưng chỉ 16 % ở lần 1 (281 → 237 s): thời gian dao động
giữa hai lần chạy, còn số dòng state và số dòng ghi ra thì giống hệt nhau.

![E2 đang chạy](img/exp-k8s/e2_window_running.png)

### E3 — Scale-out (cùng 530 958 bản ghi ngày 24/11, cả 3 loại; 3 aggregate × 15m; tối đa 100 000 bản ghi/batch)
| Executor (1 core) | Đặt trên node | Thời gian (s) | Thông lượng (rec/s) | Speedup | Hiệu suất | Batch TB (s) |
|---|---|---|---|---|---|---|
| 1 | gdelt-3 | 188 | 2 818 | 1.00 | 100 % | 41.7 |
| 2 | gdelt-2, gdelt-3 | 137 | 3 868 | 1.37 | 69 % | 34.8 |
| 4 | gdelt-1, gdelt-2, gdelt-3 ×2 | 120 | 4 444 | 1.58 | 40 % | 34.5 |
| 6 | 2 executor trên mỗi node | 115 | 4 638 | 1.65 | 27 % | 35.4 |

![scale k8s](img/exp_k8s_scale.png)

Speedup dưới tuyến tính và gần như dừng từ 4 executor. Theo định luật Amdahl, speedup 1.65 ở 6 executor tương ứng
**khoảng 53 % phần việc tuần tự**. Con số này khớp cả hai điểm còn lại: dự đoán 1.31 và 1.55, đo được 1.37 và 1.58.
Trên laptop, phần tuần tự chỉ khoảng 25 %. Thêm executor chỉ rút ngắn phần tính toán song song, còn phần tuần tự
(driver lập kế hoạch micro-batch, commit state và checkpoint lên MinIO, 3 query dùng chung 1 driver) giữ nguyên,
nên thời gian một batch đứng ở khoảng 35 s từ 2 executor trở lên. Từ 4 executor, các executor còn nằm chung VM với
Kafka, MinIO và ClickHouse: CPU toàn cụm trung bình 7.3–8.4 trên 12 core.

![E3 với 6 executor trải trên 3 node](img/exp-k8s/e3_scale_6_executors.png)

### E4 — Chịu lỗi: kill cưỡng bức giữa lúc xử lý, rồi đối chiếu từng ngày
Kill driver và kill executor: nạp sẵn events + GKG ngày 23–24/11, tối đa 15 000 bản ghi/batch, kill ngay sau batch 3
(đã xử lý 119 985 bản ghi). Kill broker: kill `kafka-1`, đang làm leader của 2/6 partition topic events, trong lúc
producer đang ghi ngày 27/11. Đối chiếu: Σ events Gold 15m so với số event hợp lệ, duy nhất của Silver production.

| Sự cố | Hồi phục | Từ lúc kill → xử lý xong | Σ Gold 15m so với số event hợp lệ |
|---|---|---|---|
| Kill pod driver | K8s tạo pod driver mới; batch đầu tiên sau **84 s** (lập lịch pod, khởi động JVM, xin executor, đọc checkpoint) | 233 s | 23/11: 101 301 = 101 301 · 24/11: 112 458 = 112 458 |
| Kill 1 pod executor | Executor thay thế chạy sau **26 s**; batch đầu tiên sau 56 s | 262 s | 101 301 = 101 301 · 112 458 = 112 458 |
| Kill broker `kafka-1` | Broker sẵn sàng lại sau **73 s**; producer không có lần gửi nào thất bại (168 903 bản ghi) | — | 27/11: 88 137 = 88 137 |

Cả 3 case đều **chính xác**: không có bản ghi nào bị watermark loại. Sau khi kill driver và executor, batch đang dở
được chạy lại, nên ClickHouse nhận thêm 41 và 44 phiên bản trùng của các dòng Gold. ReplacingMergeTree gộp chúng
lại, nên kết quả cuối không mất và không trùng (effectively exactly-once, đúng như §5). Khi kill broker, các
partition do `kafka-1` làm leader chuyển sang broker khác (RF=3, `min.insync.replicas=2`), và producer idempotent
gửi lại các lần ghi dở mà không tạo bản trùng.

![E4 kill driver: pod driver mới đang khởi động](img/exp-k8s/e4_kill_driver.png)
![E4 kill executor: còn exec-2, batch vẫn chạy](img/exp-k8s/e4_kill_executor.png)
![E4 kill broker: kafka-1 Pending, producer vẫn ghi](img/exp-k8s/e4_kill_kafka_broker.png)

**Bổ sung: tắt rồi bật cả 3 VM** (08/12). Lần đầu lộ ra một lỗi: k3s trên `gdelt-1` khởi động trước khi máy nhận
tên đầy đủ, nên đăng ký thành một node mới. ClickHouse, `kafka-0` và `minio-2`, có ổ local-path gắn với tên node cũ,
bị kẹt lại. Lỗi được sửa bằng cách ghim `node-name` trong cấu hình k3s (`docs/cluster-setup.md`). Lần thử thứ hai
hồi phục không cần thao tác tay: cả 17 pod chạy lại sau khoảng 2.5 phút, Spark xử lý batch mới sau khoảng 5 phút,
producer live đẩy bù đúng từ mốc đã dừng.

### 6.5 Điểm nghẽn: chi phí cố định của mỗi micro-batch
Số đo của production ngày 08/12 (bảng `stream_progress`) cho thấy thời gian một batch hầu như không phụ thuộc lượng
dữ liệu:

| Job | Batch có dữ liệu | Batch rỗng (0 bản ghi) |
|---|---|---|
| Gold (9 query, 2 executor) | 52–60 s | 26–38 s |
| Silver (6 query, 2 executor) | 25–27 s | 9–14 s |

Gần như toàn bộ thời gian nằm ở bước thực thi batch (`addBatch`); lập kế hoạch và ghi offset chỉ mất dưới 1 s.
Batch rỗng vẫn tốn thời gian vì khi watermark tiến lên, Spark vẫn phải nạp và commit state của cả 12 partition để
dọn state cũ. Các nguyên nhân, theo mức ảnh hưởng nhóm đánh giá:
1. **State RocksDB và checkpoint nằm trên MinIO.** Mỗi batch, mỗi partition có state phải đẩy file lên object store
   qua mạng, và object store đó lại được erasure-code trên 3 VM. Trên laptop, MinIO nằm cùng máy, batch chỉ mất
   5–11 s.
2. **Các query không chia sẻ công việc.** 9 query Gold đều tự đọc Kafka, tự parse JSON và tự khử trùng, rồi cùng
   tranh 2 core: mỗi lượt có khoảng 9 × 12 task có state.
3. **Tài nguyên nhỏ và dùng chung.** 12 vCPU chia cho Spark, Kafka, MinIO, ClickHouse và Postgres; `gdelt-1`
   thường ở mức 70–80 % CPU.
4. **Sink ClickHouse viết bằng Python** (JVM → Python → JSON → HTTP) tốn CPU, nhưng nhóm chưa đo riêng phần này.

Đây là giới hạn chung của mô hình micro-batch: mỗi batch là một job hoàn chỉnh, đồng bộ, có chi phí cố định, nên độ
trễ không xuống dưới thời gian một batch và phần cố định không song song hoá được (E3). Với GDELT, đánh đổi này chấp
nhận được: nguồn chỉ cập nhật 15 phút một lần, còn đổi lại hệ thống có exactly-once đơn giản và dùng chung một
engine cho cả batch lẫn streaming.

**Hướng tối ưu (chưa thử):**
- bật `changelogCheckpointing` của RocksDB để mỗi batch chỉ đẩy phần thay đổi;
- giảm shuffle partition từ 12 xuống 4–6 (chỉ áp dụng được cho checkpoint mới);
- cho Gold đọc Silver đã parse thay vì 9 query tự parse Kafka;
- tăng trigger lên 30–60 s cho hợp với chu kỳ 15 phút của GDELT;
- dùng executor 2 core.

**So với laptop** (đo ngày 26/11 bằng `experiments/run.py`, kết quả trong `experiments/results/` và các hình
`img/exp_*.png`): laptop đạt khoảng 14 k rec/s với 2 core và speedup 2.25 với 4 core, nhờ batch chỉ 5–11 s. Laptop
cũng dùng trigger 5 s và watermark 30 phút, nên state nhỏ hơn. Xu hướng ở hai môi trường giống nhau: thông lượng tăng
theo tải cho tới khi bão hoà, state tăng theo `size/slide`, speedup dưới tuyến tính, và chịu lỗi chính xác. Trên cụm,
số tuyệt đối thấp hơn chủ yếu vì chi phí cố định mỗi batch lớn hơn khi state và checkpoint đi qua mạng.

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
- Thông lượng trên cụm bị giới hạn bởi chi phí cố định mỗi micro-batch (§6.5); các hướng tối ưu ở §6.5 chưa được thử.
  Chưa thử mất hẳn 1 node MinIO trên cụm (E4 mới kill broker Kafka, driver và executor).
- ClickHouse, Postgres (catalog) và control-plane k3s mới có 1 bản sao.
- Spark micro-batch trên cụm có độ trễ 30–85 s (độ tươi Gold p95, §6). Stretch goal: so sánh với Flink, xử lý dữ liệu trễ bằng watermark dài hơn,
  gửi cảnh báo khi có burst.
- Baseline mới tính trên 2 ngày (máy dev); trên cụm dùng 28 ngày lịch sử.

## 9. Tái lập
Toàn bộ mã nguồn, manifest và hướng dẫn dựng lại hệ thống: https://github.com/hoangdon1804/gdelt-stream.
`README.md` gồm chạy thử trên một máy (docker compose), dựng cụm 3 node (tạo VM, cài k3s, build image, triển khai,
nạp lịch sử, kiểm tra), chạy thí nghiệm (`experiments/run_k8s.py`) và test. Chi tiết thêm: `docs/cluster-setup.md`
(các lựa chọn mạng, kind), `docs/processing.md` (xử lý), `docs/operations.md` (vận hành, khôi phục).
