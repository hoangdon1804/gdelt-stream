# Hướng dẫn cho người thuyết trình

Tài liệu này dành cho người **chưa tham gia làm dự án** nhưng sẽ trình bày nó. Đọc từ đầu đến cuối mất khoảng
45 phút. Sau khi đọc, bạn sẽ giải thích được: dự án giải quyết bài toán gì, dữ liệu đi qua những đâu, vì sao chọn
từng công nghệ, hệ thống đã được kiểm chứng ra sao, và cách trả lời các câu hỏi thường gặp.

Không cần đọc code. Mỗi phần có ghi tài liệu gốc để tra khi cần chi tiết.

---

## 0. Tóm tắt trong 1 phút

> Mỗi 15 phút, dự án GDELT công bố danh sách các sự kiện được báo chí khắp thế giới nhắc tới. Nhóm xây một
> hệ thống **xử lý dữ liệu dạng luồng (streaming)** chạy trên **3 máy ảo Google Cloud** quản lý bằng
> **Kubernetes**. Hệ thống tự tải dữ liệu GDELT, đưa qua **Kafka**, xử lý bằng **Spark**, lưu vào **Iceberg**
> và **ClickHouse**, rồi hiển thị trên **Grafana**. Kết quả chính là phát hiện **chủ đề đang nổi lên**: những
> chủ đề, người, tổ chức được nhắc nhiều bất thường so với lịch sử của chính nó. Hệ thống được thiết kế để
> **không mất và không trùng dữ liệu** khi có máy hoặc tiến trình bị lỗi, và để **mở rộng** bằng cách thêm máy
> xử lý.

Ba ý cần nhớ khi trình bày: **phát hiện tin nổi lên gần thời gian thực**, **phân tán trên nhiều máy**,
**đúng dữ liệu kể cả khi có sự cố**.

---

## 1. Bài toán

**Câu hỏi nghiên cứu** (đề tài Project 2 – Global News Event Stream Analytics with GDELT):

> Làm sao một nền tảng streaming phân tán phát hiện được các sự kiện đang nổi lên và những thay đổi đáng kể
> trong mức độ chú ý của tin tức toàn cầu, với độ trễ thấp và phục hồi đúng khi có sự cố?

Nói đơn giản: khi một tin nóng xảy ra (một vụ trộm ở lâu đài Windsor, một nghệ sĩ nổi tiếng mắc bệnh…), báo
chí khắp thế giới đồng loạt nhắc tới. Hệ thống phải **nhận ra sự tăng đột biến đó trong vài phút**, thay vì chờ
đến cuối ngày mới tổng hợp.

Đề bài yêu cầu (xem `BTL/BDSP_6_Project_Topics_2026-1.pdf`):
- Tự động lấy dữ liệu GDELT và đưa vào Kafka; lưu dữ liệu gốc **không sửa được**.
- Xử lý streaming: đếm sự kiện theo quốc gia và thời gian, chủ đề nổi lên, tập trung địa lý, cửa sổ trượt
  15 phút / 1 giờ / 24 giờ, phát hiện bùng nổ so với lịch sử.
- **Hàm bắt buộc:** "chủ đề nào tăng mạnh nhất ở cửa sổ mới nhất so với hành vi lịch sử?"
- Chạy trên **Kubernetes**, nhiều máy; có thí nghiệm **mở rộng** và **gây lỗi**.
- Dashboard và báo cáo.

---

## 2. Dữ liệu GDELT

**GDELT** (Global Database of Events, Language, and Tone) là dự án miễn phí đọc tin tức từ hàng nghìn nguồn
trên thế giới bằng hơn 100 ngôn ngữ. Cứ **15 phút** nó công bố 3 file nén:

| Loại file | Một dòng là gì | Ví dụ thông tin | Số dòng/ngày | Dung lượng nén/ngày |
|---|---|---|---|---|
| **Events** | một sự kiện | ai làm gì với ai, ở đâu, mức độ hợp tác/xung đột | ~110 nghìn | ~6 MB |
| **Mentions** | một lần một bài báo nhắc tới một sự kiện | nguồn tin, đường link, độ tin cậy | ~285 nghìn | ~9 MB |
| **GKG** (Global Knowledge Graph) | một bài báo | chủ đề (themes), người, tổ chức, địa điểm, sắc thái (tone) | ~108 nghìn | ~420 MB |

Vài khái niệm của GDELT sẽ gặp trên dashboard:
- **CAMEO code**: mã loại sự kiện (01 = phát biểu công khai … 14 = biểu tình … 19 = giao tranh, 20 = bạo lực quy mô lớn).
- **QuadClass**: 4 nhóm lớn: 1 hợp tác lời nói, 2 hợp tác hành động, 3 xung đột lời nói, 4 xung đột hành động.
- **Goldstein**: điểm từ −10 (rất xung đột) đến +10 (rất hợp tác).
- **Tone**: sắc thái bài báo, âm là tiêu cực, dương là tích cực.
- **Theme**: nhãn chủ đề do GDELT gán, ví dụ `TAX_FNCACT_BURGLARS` (kẻ trộm), `TAX_DISEASE_PROSTATE_CANCER`.

**Dữ liệu dùng trong dự án:** 60 ngày (2026-10-09 → 2026-12-07) để làm lịch sử, cộng dữ liệu mới hằng ngày.
Khoảng 17 nghìn file nén, cỡ 23 GB, tương ứng khoảng 28 triệu bản ghi. Đề khuyến nghị 20–100 GB, nên đạt yêu
cầu. *(Số liệu cuối cùng sẽ được cập nhật sau khi nạp xong.)*

**Vì sao "phát lại" (replay) dữ liệu cũ?** Tốc độ thật của GDELT chỉ khoảng 5–6 bản ghi/giây, quá nhẹ để thử
hệ thống phân tán. Vì vậy hệ thống có thể **phát lại** dữ liệu lịch sử với tốc độ tuỳ chỉnh (ví dụ ×900: 15 phút
tin tức trong 1 giây) để tạo tải lớn và lặp lại được thí nghiệm. Ngoài ra nó vẫn chạy **live**, nhận dữ liệu mới
mỗi 15 phút.

---

## 3. Bức tranh tổng thể

Hãy hình dung một **dây chuyền nhà máy**: nguyên liệu (file GDELT) vào kho, được chuyển qua băng chuyền, chế
biến qua hai công đoạn, cất vào kho thành phẩm, rồi bày lên quầy cho khách xem.

```
 GDELT (mỗi 15 phút 3 file)
   │  ① Downloader: tải file, kiểm tra MD5
   ▼
 MinIO  ─ BRONZE: file gốc, khoá không cho sửa/xoá              "kho nguyên liệu"
   │  ② Producer: đọc file, tách thành từng bản ghi, gửi theo thứ tự thời gian
   ▼
 Kafka  ─ 3 topic: events · mentions · gkg                       "băng chuyền"
   │  ③ Spark Structured Streaming (chạy liên tục)
   ├──► SILVER: làm sạch, ép kiểu, loại trùng      ──► Iceberg (trên MinIO) + ClickHouse
   └──► GOLD: đếm theo cửa sổ 15 phút / 1 giờ / 24 giờ ──► ClickHouse
                │  ④ batch-gold (chạy theo lô): tính lại chính xác + "mức bình thường" lịch sử
                ▼
          ClickHouse: bảng + view "emerging topics", "country bursts"   "kho thành phẩm"
                ▼
          ⑤ Grafana: 2 dashboard                                      "quầy trưng bày"
```

Toàn bộ các khối trên chạy dưới dạng **container** trên cụm **Kubernetes** gồm 3 máy ảo.

---

## 4. Từng công nghệ: là gì, làm gì trong dự án, vì sao chọn

| Công nghệ | Là gì (một câu) | Vai trò trong dự án | Vì sao chọn |
|---|---|---|---|
| **Google Cloud (Compute Engine)** | Thuê máy ảo theo giờ | 3 máy ảo e2-standard-4 (4 CPU, 16 GB RAM, 80 GB SSD) ở Singapore | Có 300 USD dùng thử; 3 máy cùng mạng nội bộ |
| **Kubernetes (k3s)** | Hệ thống điều phối container: quyết định chạy gì trên máy nào, tự khởi động lại khi chết | Quản lý toàn bộ các thành phần trên 3 máy | Đề bắt buộc K8s; k3s là bản nhẹ, cài 1 lệnh |
| **MinIO** | Kho lưu trữ đối tượng tương thích Amazon S3 | Lưu file gốc (Bronze), bảng Iceberg, checkpoint của Spark | Chuẩn S3 nên Spark/Iceberg dùng trực tiếp; chạy phân tán 3 máy, mất 1 máy vẫn hoạt động |
| **Kafka** | Hàng đợi thông điệp phân tán, lưu bền | "Băng chuyền" giữa phần thu thập và phần xử lý | Tách bên gửi và bên xử lý; đọc lại được; 3 bản sao nên mất 1 máy không mất dữ liệu |
| **Spark Structured Streaming** | Engine xử lý dữ liệu lớn, chạy liên tục theo từng lô nhỏ (micro-batch) | Làm sạch (Silver) và tổng hợp theo cửa sổ thời gian (Gold) | Một engine cho cả streaming và batch; ghi Iceberg chính xác một lần; có sẵn loại trùng theo watermark |
| **RocksDB** | Cơ sở dữ liệu key-value nhúng | Lưu "trạng thái" của Spark (các bộ đếm theo cửa sổ) ngoài bộ nhớ Java | Trạng thái cửa sổ 24 giờ lên tới hàng triệu dòng |
| **Apache Iceberg** | Định dạng bảng cho data lake: biến file trên S3 thành bảng có giao dịch (ACID) | Lưu Silver và Gold chính xác, lâu dài | Ghi an toàn khi có lỗi, xem lại dữ liệu cũ (time travel), đổi schema được |
| **PostgreSQL** | CSDL quan hệ | "Danh mục" (catalog) của Iceberg: bảng nào nằm ở đâu | Đơn giản, bền |
| **ClickHouse** | CSDL dạng cột cho truy vấn phân tích nhanh | Phục vụ dashboard: bảng Silver/Gold, các view phát hiện nổi lên | Truy vấn hàng triệu dòng trong mili giây; chỉ 1 pod, nhẹ hơn Druid |
| **Grafana** | Công cụ dashboard | 2 dashboard: phân tích tin tức và sức khoẻ pipeline | Kết nối ClickHouse; tự làm mới |
| **Python** | | Downloader, producer, các job Spark (PySpark) | Nhóm quen; thư viện tốt |

**Kiến trúc "huy chương" (medallion):**
- **Bronze**: dữ liệu gốc y nguyên, không ai sửa được. Lỗi ở bước sau thì luôn xử lý lại được từ đây.
- **Silver**: đã làm sạch: đúng kiểu dữ liệu, bỏ bản ghi hỏng, bỏ trùng.
- **Gold**: đã tổng hợp, sẵn sàng trả lời câu hỏi nghiệp vụ (đếm theo quốc gia, chủ đề, nguồn tin, cửa sổ thời gian).

---

## 5. Dữ liệu đi qua hệ thống như thế nào

### ① Thu thập (downloader)
- Một tiến trình chạy liên tục, **mỗi phút** kiểm tra GDELT có file mới không; tải về, kiểm tra **MD5** (chống
  file hỏng), ghi vào MinIO bucket `gdelt-raw`.
- Bucket bật **object lock**: file đã ghi thì **không xoá, không ghi đè được**. Đó là yêu cầu "immutable raw storage".
- GDELT đôi khi công bố trễ khoảng 1 giờ. Downloader quét lại 6 giờ gần nhất để vá các file đến muộn.
- Job **backfill** dùng một lần để tải dữ liệu lịch sử (60 ngày).

### ② Đưa vào Kafka (producer)
- Đọc file từ Bronze, tách thành từng dòng, chuyển thành JSON, gửi vào topic `gdelt.events`, `gdelt.mentions`,
  `gdelt.gkg`.
- Mỗi bản ghi kèm `event_time` (thời điểm sự kiện theo GDELT) và `ingest_ts` (thời điểm gửi) để đo độ trễ.
- Gửi theo **nhóm 15 phút** và đúng **thứ tự thời gian**, để 3 loại file của cùng 15 phút đến cùng lúc.
- Có **checkpoint**: chết giữa chừng thì chạy lại từ nhóm cuối cùng đã gửi xong.
- Kafka: 3 broker, mỗi topic 6 partition, **mỗi bản ghi có 3 bản sao** trên 3 máy (RF=3), và ghi chỉ thành công
  khi ít nhất 2 bản sao đã nhận (min.insync.replicas=2).

### ③ Xử lý streaming (Spark)
Hai ứng dụng chạy liên tục, mỗi ứng dụng gồm 1 **driver** (điều phối) và nhiều **executor** (làm việc), tất cả
là pod Kubernetes:
- **spark-silver** (6 query): parse JSON → ép kiểu → kiểm tra chất lượng (mã CAMEO hợp lệ, toạ độ hợp lệ…) →
  **loại trùng** → ghi vào Iceberg và ClickHouse.
- **spark-gold** (9 query = 3 loại tổng hợp × 3 cỡ cửa sổ):
  - `events`: số sự kiện theo quốc gia, loại CAMEO, QuadClass
  - `terms`: số bài theo chủ đề / người / tổ chức
  - `sources`: số lần nhắc theo nguồn tin
  - × cửa sổ **15 phút** (không chồng lấn), **1 giờ** (trượt mỗi 15 phút), **24 giờ** (trượt mỗi giờ)

Cứ khoảng 10 giây Spark xử lý một **micro-batch** gồm tất cả dữ liệu mới trong Kafka.

### ④ Tính lịch sử (batch-gold)
Job chạy theo lô, đọc Silver trong Iceberg, tính lại Gold 15 phút **chính xác tuyệt đối** và tính **baseline**:
trung bình và độ lệch chuẩn của từng chủ đề và từng quốc gia trong 28 ngày trước. Đây là "mức bình thường" để
so sánh.

### ⑤ Phục vụ và hiển thị
ClickHouse giữ các bảng Gold và các view phân tích; Grafana truy vấn ClickHouse và vẽ biểu đồ.

---

## 6. Các khái niệm streaming cần nắm (hay bị hỏi)

| Khái niệm | Giải thích dễ hiểu | Trong dự án |
|---|---|---|
| **Batch và streaming** | Batch: gom cả ngày rồi xử lý một lần. Streaming: xử lý liên tục khi dữ liệu đến | Streaming cho kết quả gần thời gian thực; batch để tính lại chính xác và tính baseline |
| **Micro-batch** | Streaming kiểu Spark: cứ vài giây xử lý một lô nhỏ | Trigger 10 giây |
| **Event time và processing time** | Thời điểm sự việc xảy ra, so với thời điểm hệ thống xử lý nó | Cửa sổ tính theo **event time**, nên phát lại dữ liệu cũ vẫn ra kết quả đúng |
| **Cửa sổ (window)** | Nhóm dữ liệu theo khoảng thời gian. *Tumbling*: không chồng lấn. *Sliding*: chồng lấn, trượt đều | 15m tumbling; 1h trượt 15'; 24h trượt 1h |
| **Watermark** | Mốc "dữ liệu cũ hơn mốc này coi như đến quá trễ và bỏ qua", để Spark biết khi nào đóng cửa sổ và giải phóng bộ nhớ | Gold 2 giờ, Silver 6 giờ (vì GDELT có lúc trễ ~1 giờ). Số dòng bị bỏ được **đo** (`rows_dropped_by_watermark`) |
| **State (trạng thái)** | Các bộ đếm Spark phải nhớ giữa các micro-batch | Lưu trong RocksDB, sao lưu lên MinIO |
| **Checkpoint** | Spark ghi lại "đã đọc tới đâu trong Kafka, trạng thái hiện tại là gì" | Chết thì khởi động lại đúng chỗ, không đọc lại từ đầu, không bỏ sót |
| **At-least-once / exactly-once** | Mỗi bản ghi được xử lý *ít nhất* một lần (có thể trùng), so với *đúng* một lần | Kafka → Iceberg: exactly-once. Kafka → ClickHouse: at-least-once nhưng ClickHouse tự gộp bản trùng theo khoá, nên kết quả cuối **không trùng** ("effectively exactly-once") |
| **Idempotent** | Làm lại nhiều lần vẫn ra cùng kết quả | Producer Kafka idempotent; ghi ClickHouse idempotent |
| **Partition và replication** | Chia dữ liệu thành nhiều phần để xử lý song song; nhân bản để không mất khi hỏng máy | Kafka 6 partition × 3 bản sao; MinIO erasure coding (mất 1 máy vẫn đọc/ghi được) |
| **Backfill / replay** | Tải dữ liệu quá khứ / phát lại dữ liệu cũ vào hệ thống | Dùng để nạp 60 ngày lịch sử và tạo tải cho thí nghiệm |
| **Scale-out** | Tăng sức xử lý bằng cách thêm máy hoặc thêm executor, thay vì mua máy to hơn | Đổi biến `EXECUTORS` = 1/2/4 |

---

## 7. Hàm phân tích chính: "chủ đề nào đang nổi lên?"

Đây là **yêu cầu bắt buộc** của đề, và là phần nên dành nhiều thời gian nhất khi trình bày.

**Ý tưởng:** một chủ đề "nổi lên" khi số bài nhắc tới nó trong cửa sổ mới nhất **cao bất thường so với chính
nó** trong quá khứ. Không so với chủ đề khác: chủ đề lúc nào cũng nhiều bài (ví dụ "kinh tế") chưa chắc đang nổi.

**Công thức** (view `v_emerging_terms` trong ClickHouse):

```
z = (số bài hiện tại − trung bình lịch sử) / √(độ lệch chuẩn lịch sử² + 1)
```

- Trung bình và độ lệch chuẩn tính trên cùng cỡ cửa sổ, trong 28 ngày trước (bảng baseline do batch-gold tính).
- **z càng lớn càng bất thường.** z = 4 nghĩa là cao hơn mức bình thường 4 lần độ lệch chuẩn.
- **+1 ở mẫu** để chủ đề hiếm (độ lệch chuẩn gần 0) không bị thổi phồng vô lý.
- Chủ đề chưa từng xuất hiện thì có z bằng chính số bài, nên được đánh dấu là "mới".
- Kèm thêm `ratio = (số bài + 1) / (trung bình + 1)`: hiện tại gấp bao nhiêu lần bình thường.

Đây là thống kê đơn giản, **giải thích được**, không dùng machine learning. Đó là lựa chọn có chủ ý: ai cũng
kiểm tra lại được vì sao một chủ đề bị đánh dấu.

**Ví dụ thật hệ thống đã phát hiện** (khi thử trên máy dev):
- 25/11: *andy taylor* (74 bài, bình thường 0,08 bài, z ≈ 70), *duran duran*, `TAX_DISEASE_PROSTATE_CANCER`.
  Đó là tin nhạc sĩ Andy Taylor của ban Duran Duran mắc ung thư tiền liệt tuyến.
- 24/11: `TAX_FNCACT_BURGLARS`, *windsor castle*, *norfolk police*. Đó là vụ đột nhập ở Windsor.

Tương tự, view `v_country_bursts` phát hiện **quốc gia** có số sự kiện bùng nổ so với mức bình thường (z ≥ 4).

---

## 8. Hạ tầng thực tế trên Google Cloud

| Máy | Cấu hình | Vai trò Kubernetes | Chạy những gì (ngoài phần dùng chung) |
|---|---|---|---|
| gdelt-1 | 4 vCPU, 16 GB RAM, 80 GB SSD | server (điều khiển) | ClickHouse |
| gdelt-2 | như trên | agent | |
| gdelt-3 | như trên | agent | |

- Mỗi máy có 1 pod MinIO và 1 broker Kafka (tổng 3 + 3). Spark driver/executor, Postgres, Grafana, downloader
  do Kubernetes tự xếp vào máy còn trống.
- Vùng `asia-southeast1` (Singapore). Ba máy nói chuyện qua mạng nội bộ của Google.
- **Không mở cổng ra internet.** Muốn xem Grafana thì dùng đường hầm SSH (lệnh ở mục 10) để bảo mật: cơ sở dữ
  liệu không bị lộ ra ngoài.
- Chi phí khoảng 13 USD/ngày khi 3 máy chạy, trừ vào 300 USD credit dùng thử.
- Tài nguyên được khai báo trong thư mục `k8s/` (Infrastructure as Code); triển khai bằng `scripts/deploy.sh`.

---

## 9. Đã kiểm chứng những gì

### Tính đúng đắn
Phép kiểm tra dùng xuyên suốt: với mỗi ngày, **số sự kiện hợp lệ đếm thẳng từ file gốc = số dòng Silver = tổng
Gold 15 phút = số dòng Iceberg**. Trên dữ liệu thử 23–25/11 cả bốn khớp tuyệt đối (101 301 / 112 458 / 116 928).

### Thí nghiệm hệ thống (đo trên 1 laptop, `docs/report.md` mục 6)
| Thí nghiệm | Kết quả chính | Ý nghĩa để nói |
|---|---|---|
| **E1 Thông lượng** | Theo kịp tới ~10 nghìn bản ghi/s; ở 20 nghìn/s bão hoà ~14 nghìn/s, độ trễ tăng gấp đôi | Có giới hạn rõ ràng; muốn hơn thì thêm executor |
| **E2 Cỡ cửa sổ** | Cửa sổ 24h: trạng thái lớn gấp 24 lần, chậm gấp 3,7 lần so với 15m | Đánh đổi: cửa sổ ngắn nhạy với tin mới; cửa sổ dài ổn định nhưng đắt |
| **E3 Mở rộng** | 1 → 2 → 4 core: tăng tốc 1,0 → 1,58 → 2,25 lần | Mở rộng được nhưng không tuyến tính; khoảng 25% phần việc phải làm tuần tự (định luật Amdahl) |
| **E4 Chịu lỗi** | Kill driver Spark: chạy lại sau 16 giây, xử lý tiếp từ checkpoint, số liệu cuối **khớp tuyệt đối** | Không mất, không trùng |

Các tình huống lỗi khác đã thử: kill executor giữa lúc xử lý (Spark tính lại phần dở, kết quả vẫn đúng); kill
producer giữa chừng (gửi lại nhóm dở, Silver loại bản trùng); mất 1 máy MinIO hoặc 1 broker Kafka (vẫn đọc/ghi
được).

### Sự cố thật khi chạy trên cụm Google Cloud (ngày 08/12)
Đây là chất liệu tốt cho phần "chịu lỗi", vì là sự cố thật chứ không phải dàn dựng:
- **Executor Spark bị hết RAM (OOM) khi nạp 2 tuần dữ liệu cùng lúc.** Kubernetes tự tạo executor mới, Spark
  khôi phục từ checkpoint, **không mất dữ liệu**. Nguyên nhân: trạng thái RocksDB nằm ngoài bộ nhớ Java nên
  vượt giới hạn container. Cách sửa: tăng bộ nhớ ngoài heap và giới hạn bộ nhớ RocksDB. Bài học: nạp lịch sử
  cần nhiều tài nguyên hơn chạy live rất nhiều; cấu hình phải dựa trên đo đạc.
- **Grafana không thấy dữ liệu** vì Kubernetes tự thêm biến môi trường trùng tên với biến cấu hình. Đây là lỗi
  chỉ lộ ra trên Kubernetes thật.
- Suốt quá trình, số dòng bị watermark loại bỏ = **0**.

> Lưu ý trung thực: thí nghiệm E1–E4 đo trên 1 laptop. Thí nghiệm trên cụm 3 máy đang được chạy lại; nếu đã có
> số liệu mới thì dùng số liệu cụm.

---

## 10. Dashboard

Mở dashboard (cần quyền vào project `gdelt-bigdata` và đã cài `gcloud`):
```bash
gcloud compute ssh gdelt-1 --zone asia-southeast1-b -- -N -L 3000:gdelt-1:30300
# giữ cửa sổ này mở, rồi vào http://localhost:3000
```
Giờ hiển thị là giờ Việt Nam (UTC+7). Chọn khoảng thời gian ở góc trên bên phải.

**Dashboard 1 – "GDELT – Global News Analytics"** (cho người dùng nghiệp vụ):
| Khu vực | Đọc thế nào |
|---|---|
| Overview | Tổng số sự kiện, bài báo, lượt nhắc; thời điểm sự kiện mới nhất; độ trễ p95 |
| Events over time | Số sự kiện mỗi 15 phút theo QuadClass (hợp tác/xung đột); top 6 quốc gia |
| Geography | Bản đồ mật độ sự kiện; bảng top quốc gia |
| **Emerging topics & bursts** | **Chủ đề tăng nhanh nhất** ở cửa sổ mới nhất (cột z, có tô màu); quốc gia bùng nổ; diễn biến 6 chủ đề nổi nhất. Biến trên cùng: cỡ cửa sổ, số bài tối thiểu, loại term |
| Event categories & media | Phân bố loại sự kiện CAMEO; top themes; top nguồn tin |

**Dashboard 2 – "GDELT – Streaming Pipeline"** (cho kỹ thuật, dùng khi nói về hiệu năng và chịu lỗi):
| Khu vực | Đọc thế nào |
|---|---|
| Throughput | Số bản ghi/giây mỗi query xử lý |
| Latency & backlog | Thời gian mỗi micro-batch; độ trễ từ lúc gửi tới lúc vào ClickHouse; độ tươi của Gold |
| State & late data | Số dòng trạng thái RocksDB; **số dòng bị watermark loại** (lý tưởng là 0) |
| Latest status per query | Trạng thái mới nhất của 15 query |

Panel "Kafka lag" luôn hiện 0 do cách Spark báo cáo chỉ số này. Đừng dùng nó để nói hệ thống "không bị trễ";
hãy dùng panel độ trễ và độ tươi.

---

## 11. Gợi ý kịch bản thuyết trình (15–20 phút)

| # | Slide | Nội dung | Thời gian |
|---|---|---|---|
| 1 | Bài toán | Câu hỏi nghiên cứu; ví dụ tin Duran Duran / Windsor | 1,5' |
| 2 | Dữ liệu GDELT | 3 loại file, 15 phút/lần, quy mô 60 ngày ~23 GB | 1,5' |
| 3 | Kiến trúc tổng thể | Sơ đồ mục 3, dẫn từ trái sang phải | 2' |
| 4 | Lựa chọn công nghệ | Bảng mục 4: mỗi công nghệ một lý do | 2' |
| 5 | Bronze / Silver / Gold | Mô hình dữ liệu và quy tắc chất lượng | 1,5' |
| 6 | Xử lý streaming | Cửa sổ, watermark, checkpoint (mục 6) | 2' |
| 7 | Phát hiện chủ đề nổi lên | Công thức z, ví dụ thật (mục 7) | 2' |
| 8 | Triển khai trên K8s / GCP | 3 máy, pod phân bố, bảo mật (mục 8) | 1,5' |
| 9 | Thí nghiệm | E1–E4 và biểu đồ `docs/img/` (mục 9) | 2,5' |
| 10 | Chịu lỗi thực tế | Sự cố OOM thật và cách hệ thống tự phục hồi | 1' |
| 11 | **Demo** | Dashboard: emerging topics, bản đồ, pipeline | 2' |
| 12 | Hạn chế và hướng phát triển | Mục 12 | 1' |

**Kịch bản demo (2 phút):**
1. Mở dashboard Analytics, chọn 24 giờ gần nhất: chỉ số tổng quan, biểu đồ theo thời gian, bản đồ.
2. Kéo xuống "Fastest-rising topics": đọc 2–3 chủ đề có z cao nhất và giải thích ý nghĩa (tra nhanh tin tức nếu cần).
3. Đổi cỡ cửa sổ 15m ↔ 1h: cửa sổ ngắn nhạy hơn nhưng nhiễu hơn.
4. Chuyển sang dashboard Pipeline: số bản ghi/giây, độ trễ, rows dropped = 0.
5. (Nếu được phép) kill một pod Spark trước lớp, rồi chỉ cho thấy nó tự khởi động lại và xử lý tiếp.

Mẹo: bật VM sớm 15–30 phút trước buổi demo để hệ thống bổ sung dữ liệu; kiểm tra đường hầm SSH trước khi lên trình bày.

---

## 12. Hạn chế (nên tự nói ra trước khi bị hỏi)

- ClickHouse, Postgres và bộ điều khiển k3s chỉ có 1 bản. Hỏng máy gdelt-1 thì phần phục vụ dừng tạm thời
  (dữ liệu vẫn an toàn trong MinIO).
- Spark xử lý theo micro-batch nên độ trễ cỡ giây đến chục giây. Flink có thể thấp hơn (hướng phát triển).
- Dữ liệu đến trễ hơn watermark (2 giờ) bị bỏ, nhưng có đo và hiển thị.
- Phát hiện nổi lên dùng thống kê z-score, chưa xử lý mùa vụ theo giờ trong ngày.
- Tài nguyên giới hạn bởi tài khoản dùng thử (tối đa 12 vCPU).

---

## 13. Câu hỏi thường gặp và cách trả lời

**Vì sao không dùng một CSDL bình thường như MySQL?**
Dữ liệu đến liên tục và lớn (hàng trăm nghìn bản ghi/ngày, phát lại hàng chục nghìn/giây); cần cửa sổ thời
gian, loại trùng, chịu lỗi và mở rộng trên nhiều máy. Hệ streaming phân tán sinh ra cho việc này. ClickHouse vẫn
là CSDL, nhưng dạng cột, tối ưu cho truy vấn phân tích.

**Vì sao cần Kafka, sao không cho Spark đọc thẳng file?**
Kafka tách bên gửi và bên xử lý: Spark chết thì dữ liệu vẫn nằm trong Kafka chờ, không mất. Kafka cũng cho đọc
lại và có 3 bản sao.

**Vì sao vừa Iceberg vừa ClickHouse?**
Iceberg là kho lâu dài, chính xác, rẻ (nằm trên MinIO), dùng cho batch và tính lại. ClickHouse là kho phục vụ
truy vấn nhanh cho dashboard. Đây là mô hình phổ biến: lakehouse + OLAP serving.

**Vì sao Spark mà không phải Flink?**
Một engine dùng chung cho cả streaming và batch (baseline); ghi Iceberg exactly-once sẵn có; nhóm quen PySpark.
Đánh đổi: độ trễ cỡ giây thay vì mili giây, chấp nhận được vì GDELT chỉ cập nhật 15 phút một lần.

**Làm sao biết kết quả đúng?**
Đối chiếu từng ngày: số sự kiện trong file gốc = Silver = tổng Gold = Iceberg (mục 9). Kể cả sau khi cố tình
kill tiến trình.

**Máy chết thì sao?**
Kubernetes tự khởi động lại pod; Spark tiếp tục từ checkpoint; Kafka và MinIO có bản sao trên máy khác. Đã thử:
kill driver, kill executor, kill broker, mất 1 node MinIO; và gặp thật sự cố hết RAM trên cụm.

**Exactly-once nghĩa là gì, có thật không?**
Với Iceberg: có, Spark ghi offset Kafka và commit bảng cùng nhau. Với ClickHouse: Spark có thể ghi lại một lô sau
khi lỗi (at-least-once), nhưng bảng ReplacingMergeTree gộp các dòng cùng khoá, nên kết quả cuối không trùng.

**Watermark là gì, có làm mất dữ liệu không?**
Là ngưỡng để Spark biết khi nào cửa sổ có thể đóng. Dữ liệu trễ hơn 2 giờ (Gold) sẽ bị bỏ. Đã chọn 2 giờ vì
GDELT trễ tối đa khoảng 1 giờ. Số dòng bị bỏ được đo, và hiện bằng 0.

**Hệ thống mở rộng thế nào?**
Thêm executor Spark (đổi `EXECUTORS`), thêm partition Kafka, thêm node Kubernetes. Thí nghiệm E3 cho tăng tốc
2,25 lần với 4 core.

**Sao phải phát lại dữ liệu cũ, như vậy có còn là "thời gian thực" không?**
Hệ thống chạy live thật (nhận file mới mỗi 15 phút). Phát lại dùng để nạp lịch sử làm baseline và để tạo tải lớn
lặp lại được cho thí nghiệm; nhờ tính theo event time nên kết quả giống hệt khi chạy thật.

**Dữ liệu lớn cỡ nào?**
60 ngày, khoảng 17 nghìn file nén, ~23 GB, ~28 triệu bản ghi; thêm khoảng 435 MB và 470 nghìn bản ghi mỗi ngày.

---

## 14. Bảng thuật ngữ nhanh

| Thuật ngữ | Nghĩa |
|---|---|
| Pod | Đơn vị chạy nhỏ nhất của Kubernetes (một hoặc vài container) |
| Node | Một máy trong cụm Kubernetes |
| Deployment / StatefulSet / Job | Kiểu chạy: dịch vụ không trạng thái / có ổ đĩa riêng ổn định / chạy một lần rồi kết thúc |
| Topic / partition / broker | Kênh dữ liệu Kafka / phần chia nhỏ của kênh / máy chủ Kafka |
| Offset | Số thứ tự bản ghi trong một partition Kafka |
| Driver / executor | Tiến trình điều phối / tiến trình làm việc của Spark |
| Erasure coding | Kỹ thuật chia file và thêm phần dự phòng để mất một phần vẫn khôi phục được (như RAID) |
| Object lock | Khoá file trên S3/MinIO không cho xoá, sửa |
| ReplacingMergeTree | Loại bảng ClickHouse tự gộp các dòng trùng khoá |
| OOM (Out Of Memory) | Hết bộ nhớ, tiến trình bị hệ điều hành kill |
| NodePort / SSH tunnel | Cổng mở trên mỗi node / đường hầm mã hoá để truy cập cổng đó từ máy mình |
| z-score | Số độ lệch chuẩn mà một giá trị cách trung bình |

---

## 15. Đọc thêm

| Muốn biết thêm về | Tài liệu |
|---|---|
| Kết quả và số liệu đầy đủ | `docs/report.md` |
| Kiến trúc và lý do chọn | `docs/architecture.md` |
| Xử lý Silver/Gold, ngữ nghĩa xử lý | `docs/processing.md` |
| Dựng cụm, triển khai | `docs/cluster-setup.md` |
| Vận hành, khôi phục sự cố | `docs/operations.md` |
| Phân chia công việc | `docs/WORK_SPLIT.md` |
| Biểu đồ thí nghiệm | `docs/img/` |
