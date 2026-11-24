# Ước lượng dung lượng & kế hoạch thí nghiệm

## Ước lượng (đo thực tế 2026-11-22, chỉ `export`)
- 96 file/ngày, ~3.5 MB nén/ngày, **~59.8 k sự kiện/ngày** (~620 sự kiện/file).
- `mentions` lớn hơn nhiều (~10×) → khoảng vài trăm nghìn–triệu bản ghi/ngày.
- Đề khuyến nghị 20–100 GB *đã xử lý*, nhưng cho phép nhỏ hơn nếu vẫn có bài toán phân tán có ý nghĩa
  (velocity). Với streaming, tính "dung lượng" bằng **tốc độ replay**: 1 năm export+mentions replay ở
  `--speedup 0`/`--rate 50k` tạo tải đủ để bão hòa 3 broker.
- Kế hoạch dữ liệu: baseline lịch sử ≥ 3–6 tháng (export+mentions) làm batch baseline; thêm GKG nếu cần để đạt khối lượng.
  *Cần đo lại sau backfill và ghi vào báo cáo dữ liệu.*

## Thí nghiệm do Phần 1 hỗ trợ
| Thí nghiệm | Công cụ | Ghi chú |
|---|---|---|
| Throughput | `producer --rate R` tăng dần (5k,10k,20k,50k…) | log in `rec/s`; đo Kafka lag + CPU ở Phần 2/3 |
| Scale partition/broker | `kafka-topics --alter --partitions`, scale consumer | |
| Fault: kill broker | `kubectl delete pod kafka-1 -n gdelt` giữa lúc replay | kỳ vọng: producer idempotent không tạo trùng; RF=3/min.isr=2 giữ dữ liệu |
| Replay lặp | `--loops N` | tạo tải kéo dài |
