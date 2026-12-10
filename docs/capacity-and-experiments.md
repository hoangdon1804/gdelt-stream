# Ước lượng dung lượng & kế hoạch thí nghiệm

## Ước lượng (đo thực tế ngày 2026-11-23, 96 nhóm × 3 loại file)
| Loại | Zip/ngày | Bản ghi/ngày |
|---|---|---|
| export (events) | 6.4 MB | 102 k |
| mentions | 8.8 MB | 269 k |
| gkg | 420 MB (~10 MB giải nén/file → ~1 GB/ngày) | 101 k |
| **Tổng** | **~435 MB** | **~472 k** |

- Replay cục bộ (1 broker, `--speedup 0`) đạt ~28 k bản ghi/s, trong khi tốc độ thật chỉ ~5.5 bản ghi/s → replay ở tốc độ tối đa nhanh hơn thời gian thực ~5000×.
- Backfill 3 tháng ≈ **39 GB zip (~110 GB giải nén), ~43 triệu bản ghi** → đủ lớn so với vùng 20–100 GB mà đề khuyến nghị (cần đo lại sau khi backfill).
- Đề khuyến nghị 20–100 GB *đã xử lý*, nhưng cho phép nhỏ hơn nếu vẫn có bài toán phân tán có ý nghĩa
  (velocity). Với streaming, tính "dung lượng" bằng **tốc độ replay**: 1 năm export+mentions replay ở
  `--speedup 0`/`--rate 50k` tạo tải đủ để bão hòa 3 broker.
- Kế hoạch dữ liệu: backfill 2026-09-01 → 2026-11-24 (events + mentions + GKG) làm baseline lịch sử;
  replay 3–7 ngày gần nhất làm "stream".
- **Thực tế trên cụm GCP** (đo 10/12/2026): Bronze từ 09/10/2026, 24 GiB zip, khoảng 28.8 triệu bản ghi Silver;
  ClickHouse 5.7 GiB trên đĩa (15.5 GiB chưa nén), Iceberg 2.0 GiB. Kết quả thí nghiệm: `docs/report.md` mục 6.

## Thí nghiệm do Phần 1 hỗ trợ
| Thí nghiệm | Công cụ | Ghi chú |
|---|---|---|
| Throughput | `producer --rate R` tăng dần (5k,10k,20k,50k…) | log in `rec/s`; đo Kafka lag + CPU ở Phần 2/3 |
| Scale partition/broker | `kafka-topics --alter --partitions`, scale consumer | |
| Fault: kill producer giữa nhóm | `kubectl delete pod` job replay có `--state-key` | resume từ checkpoint; nhóm dở bị gửi lại (at-least-once) → đếm trùng trước/sau dedupe |
| Fault: mất 1 node MinIO | `kubectl delete pod minio-2` | EC:3 vẫn ghi/đọc được |
| Fault: kill broker | `kubectl delete pod kafka-1 -n gdelt` giữa lúc replay | kỳ vọng: producer idempotent không tạo trùng; RF=3/min.isr=2 giữ dữ liệu |
| Replay lặp | `--loops N` | tạo tải kéo dài |
