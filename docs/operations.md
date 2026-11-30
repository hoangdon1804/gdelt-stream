# Vận hành (bản docker compose trên 1 máy)

## Khởi động / dừng
```bash
cd ~/Projects/Bigdata/gdelt-stream/dev
docker compose up -d          # bật tất cả (hạ tầng, Spark, chế độ live, Grafana)
docker compose ps             # kiểm tra trạng thái
docker compose stop           # dừng, GIỮ dữ liệu
```
Grafana: http://localhost:3000 (giờ Việt Nam). Các service có `restart: unless-stopped` nên **tự bật lại
khi máy hoặc Docker khởi động lại**. Nếu đã chạy `docker compose stop` thì phải `up -d` lại bằng tay.

> ⚠️ Không dùng `docker compose down` nếu muốn giữ dữ liệu. Volume của compose là anonymous volume, nên
> sau `down` container mới sẽ nhận volume trống.

## Sau khi máy tắt một thời gian (tự động)
1. `downloader` khởi động rồi **tải bù từ file mới nhất đang có trong Bronze** (tối thiểu 24 h, tối đa 7 ngày).
2. `producer-live` đẩy các nhóm 15' còn thiếu vào Kafka **theo đúng thứ tự thời gian**. Một nhóm chỉ được đẩy
   khi có đủ 3 loại file, hoặc sau 20' kể từ lúc file đầu tiên của nhóm **về tới Bronze**. Vì tính theo lúc
   file về chứ không theo mốc thời gian của dữ liệu, producer không vượt lên trước lúc downloader đang tải bù.
3. Spark xử lý backlog với tốc độ khoảng 10–17 nghìn bản ghi/s, dashboard bắt kịp sau vài phút.

Mất điện dài hơn 7 ngày: tải bù bằng tay (`downloader backfill --start ... --end ...`) **trước** khi bật
`producer-live`.

## Khôi phục khi stream đã đi quá một khoảng dữ liệu bị thiếu
Dấu hiệu: dashboard có khoảng trống, `rows_dropped_by_watermark` > 0, hoặc Spark đã xử lý dữ liệu mới hơn
khoảng bị thiếu. Watermark của Spark khi đó loại phần dữ liệu cũ hơn. Quy trình đã dùng ngày 30/11/2026:

1. Dừng `producer-live`, `spark-silver`, `spark-gold`.
2. Tải đủ Bronze cho khoảng thiếu: `ingestion/.venv/bin/python -m gdelt_ingest.downloader backfill --start A --end B`
   rồi kiểm tra không còn nhóm nào thiếu file.
3. Chọn mốc cắt C (đầu khoảng bị lủng). Xoá dữ liệu stream từ C trở đi:
   - Iceberg: `DELETE FROM lake.silver.{events,mentions,gkg} WHERE event_time >= TIMESTAMP 'C'`
   - ClickHouse: `DELETE FROM gdelt.silver_* WHERE event_time >= 'C'`, `DELETE FROM gdelt.gold_* WHERE window_end > 'C'`
4. Tạo **thế hệ checkpoint Spark mới**: đổi `CHECKPOINT_ROOT` trong `dev/docker-compose.yml`
   (ví dụ `s3a://gdelt-checkpoints/run-YYYYMMDD`), giữ `STARTING_OFFSETS: latest`, rồi
   `docker compose up -d spark-silver spark-gold` và chờ 9 query sẵn sàng.
5. Đặt checkpoint của producer về ngay trước C:
   `storage.write_state(storage.client(), 'live', '<C - 15 phút, dạng YYYYMMDDHHMMSS>', [])`
6. `docker compose up -d producer-live`. Producer replay từ C tới hiện tại theo thứ tự.
7. Đối chiếu: số event hợp lệ và duy nhất trong file Bronze = Silver (ClickHouse) = Σ Gold 15m = Iceberg, theo từng ngày.
8. (Tuỳ chọn) tính lại baseline: `batch_gold.py --start ... --end ... --as-of ... --baseline-days 7`
   (dừng Spark streaming trong lúc chạy nếu máy chỉ có 16 GB RAM).

Kết quả lần khôi phục 30/11 (C = 26/11 09:00 UTC, replay khoảng 1.3 triệu bản ghi trong 75 s, Spark xử lý xong
trong khoảng 3'): số event 26/11 → 30/11 khớp tuyệt đối giữa Bronze, Silver, Gold và Iceberg
(95 311 / 88 137 / 62 526 / 56 566 / 31 171), không có bản ghi trùng, không có dòng nào bị watermark loại.

## Giới hạn RAM (máy 16 GB)
Spark silver và gold mỗi job bị giới hạn 2.5 GB. Không chạy `batch_gold.py` hay `experiments/run.py` song song
với chúng: `docker compose stop spark-silver spark-gold` trước, `up -d` lại sau. Checkpoint giữ nguyên vị trí.
