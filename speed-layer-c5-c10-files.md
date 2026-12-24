# Nhật ký sửa file trên nhánh `speed_layer`

Bảng liệt kê 10 file có sẵn đã sửa trong C5–C10. Số dòng thêm và xóa tính so với `86abb21`.

## Mã nguồn

| File | Thêm / xóa | Nội dung thay đổi |
|---|---:|---|
| `src/cryptopipe/jobs/__init__.py` | +1 / −0 | Thêm mục `stream_spread` vào bảng đăng ký `JOBS`. |
| `src/cryptopipe/jobs/stream_alerts.py` | +51 / −12 | Tách hai bước ghi Cassandra và Kafka trong `write_both()`. Cập nhật `publish()` và `run()` để chọn mức cache, đo thời gian ghi và giải phóng cache khi gặp lỗi. |
| `src/cryptopipe/jobs/stream_load.py` | +138 / −10 | Cập nhật `IsolatedProducer` và `measure()` để thống kê tải từng partition. Thêm `measure_candles()` và các tùy chọn `--ohlcv`, `--burst` trong `main()` để đo độ trễ và tải ba pha. |
| `src/cryptopipe/jobs/stream_metrics.py` | +14 / −1 | Thêm `end_offsets()` để đọc offset cuối từng partition. Bổ sung histogram độ trễ nến và bộ đếm timeout trong `StreamMetrics`. |
| `src/cryptopipe/jobs/stream_ohlcv.py` | +11 / −3 | Tách phần quản lý truy vấn khỏi `run()` thành `running_queries()` để chạy thử với topic riêng. Giữ nguyên topic mặc định. |
| `src/cryptopipe/jobs/streaming.py` | +26 / −2 | Thêm `positive_int()` cho giới hạn offset và số file trong `parser()`. Cập nhật log của `wait_queries()` để theo dõi số dòng state đã dọn, phút gần nhất của từng sàn và sàn chậm hoặc chưa có nến. |

## Kiểm thử

| File | Thêm / xóa | Nội dung thay đổi |
|---|---:|---|
| `tests/integration/test_market_alerts.py` | +107 / −0 | Thêm `test_cache_and_redelivery()` để kiểm tra cache, batch rỗng, ghi lại khi Kafka lỗi và đối chiếu ID của 3 hoặc 203 cảnh báo trên hai đích. |
| `tests/integration/test_stream_load.py` | +15 / −0 | Thêm `test_hot_symbol_distribution_and_prefill()` để kiểm tra phân bố tải khi BTC chiếm 80% và giới hạn 250 offset mỗi trigger. |
| `tests/unit/jobs/test_stream_alerts.py` | +29 / −0 | Thêm `test_cache_cleanup_and_retry_on_kafka_failure()` để kiểm tra thứ tự ghi và giải phóng cache khi Kafka lỗi rồi thử lại. |
| `tests/unit/jobs/test_streaming.py` | +35 / −0 | Thêm `test_positive_source_limits()` và `test_spread_tracks_late_and_missing_venues_across_batches()` để kiểm tra giới hạn đầu vào và tiến độ hai sàn qua nhiều batch. |
