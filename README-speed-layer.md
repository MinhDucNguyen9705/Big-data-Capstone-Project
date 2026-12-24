# Speed Layer C5–C10

Phần C bổ sung bộ đo tải và độ trễ vào `stream_load`, một job tính chênh lệch VWAP và các bài thực nghiệm về state, cache, phục hồi. Chế độ Bronze của C4 vẫn là mặc định. Xem [danh sách file](speed-layer-c5-c10-files.md) và [kế hoạch thực nghiệm](speed-layer-c5-c10-plan.md).

| Mục | Cách sử dụng | Phạm vi |
|---|---|---|
| C5 | [Bài thử state store](tests/integration/test_stream_state_store.py) | Thử provider mặc định và RocksDB trên session riêng |
| C6 | [stream_load](src/cryptopipe/jobs/stream_load.py) | Đo phân bố theo partition, tải lệch và số executor thực tế |
| C7 | `stream_load --ohlcv --burst` | Phát ba pha, chọn ngưỡng đọc Kafka tĩnh, đo thời gian xử lý tồn |
| C8 | [Bộ đo độ trễ](src/cryptopipe/jobs/stream_latency.py) | So sánh nến được truy vấn ở Cassandra với kết quả tính trước từ CSV |
| C9 | [Bài thử ghi hai đích](tests/integration/test_market_alerts.py) | So thời gian ghi cảnh báo, kiểm tra retry và giải phóng cache |
| C10 | [stream_spread](src/cryptopipe/jobs/stream_spread.py) | Ghép nến đã chốt của hai sàn thành Parquet riêng |

## Chạy thử C10 trên máy cá nhân

Đặt `TZ=UTC` cho tiến trình Python khi chạy toàn bộ bộ test. Một bài kiểm tra ma trận giá của nhóm phụ thuộc vào ngày UTC khi chuyển đổi datetime.

Dùng môi trường dự án Python 3.11, Java 17 và Spark 3.5. Chạy từ gốc Git sau khi cài đặt theo [quickstart](README.md). Các lệnh sau chỉ dùng thư mục tạm và Spark local. Chạy cả khối trong cùng một terminal.

```bash
source .venv/bin/activate
demo=$(mktemp -d)
export CRYPTO_LAKE_ROOT="file://$demo/lake"
export CRYPTO_CHECKPOINT_ROOT="$CRYPTO_LAKE_ROOT/_checkpoints"
mkdir "$demo/input"
python - "$demo/input/events.jsonl" <<'PY'
from pathlib import Path
import sys
from cryptopipe.schemas import Trade

t = 1760054100000
rows = []
for i, (venue, price, delay) in enumerate([
    ("binance", 100, 0), ("coinbase", 100.25, 0),
    ("binance", 100, 60000), ("coinbase", 99.75, 60000),
    ("binance", 100, 180000),
]):
    rows.append(Trade(symbol="BTC-USDT", exchange=venue, price=price, qty=1,
                      trade_id=str(i), event_ts=t+delay, ingest_ts=t+delay, side="buy").to_json())
Path(sys.argv[1]).write_text("\n".join(rows)+"\n")
PY
crypto job run stream_ohlcv --local --once --source "$demo/input" --sink parquet
crypto job run stream_spread --local --once --run-id demo
python - "$demo/lake/_dev/c/demo/spread_preview" <<'PY'
import sys
import pyarrow.parquet as pq
rows = pq.read_table(sys.argv[1]).sort_by("minute_utc").to_pylist()
print(rows)
assert [row["spread_bps"] for row in rows] == [25, -25]
PY
```

Giao dịch cuối đẩy watermark để chốt hai phút trước. Chạy lại riêng lệnh `stream_spread` với cùng `--run-id` để phục hồi từ checkpoint. Đổi mã lượt chạy khi thay đổi logic hoặc watermark. Không sửa file đầu vào cũ và không xóa riêng checkpoint hay kết quả của lượt đang dùng.

Job đọc hai luồng từ `gold/ohlcv_1m`, lọc từng sàn và yêu cầu khóa nến nguồn duy nhất theo sàn, mã, phút. Mỗi vế giữ watermark mặc định 2 phút. [Phép join](src/cryptopipe/transforms/stream_spread.py) chỉ ghép cùng mã và phút UTC. Khi một sàn thiếu nến, phút đó chưa có kết quả. Nếu một sàn dừng gửi, watermark chung có thể đứng yên. Trong log `streaming_batch`, `venue_minutes` giữ phút mới nhất của từng sàn theo epoch mili giây từ lúc query khởi chạy. `unseen_venues` liệt kê sàn chưa có nến, `lagging_venues` liệt kê sàn có phút mới nhất nhỏ hơn sàn kia. Đây là chênh lệch thời gian sự kiện trên toàn sàn, chưa đủ để kết luận dịch vụ mất kết nối. Kiểm tra thêm `state_rows`, `state_removed` và `watermark` khi độ lệch kéo dài.

Chênh lệch tính theo `10000 × (VWAP Coinbase − VWAP Binance) / VWAP Binance`. Số dương nghĩa là VWAP Coinbase cao hơn. USD và USDT được coi tương đương theo quy ước nhóm. Kết quả mô tả nến một phút đã đóng, chưa tính phí, tỷ giá và thanh khoản. C10 chỉ ghi dưới `_dev/c/<run_id>/`, tách khỏi bảng spread batch của D.

## Đo C6–C8 với dịch vụ thử

Dùng [hướng dẫn connector và môi trường tách biệt](tests/integration/README.md). Cần broker Kafka cho phép tạo topic tạm, HDFS, Cassandra và các JAR đúng phiên bản. Mọi thao tác ghi diễn ra trên môi trường thử. Với `--ohlcv`, mỗi lần chạy phải có một keyspace riêng tên `speed_test_*` đã tạo theo [schema](cql/schema.cql) với hai bảng `ohlcv_1m` và `latest_price` trống. Không dùng keyspace đang phục vụ nhóm. Bộ đo không tạo hay xóa keyspace.

Đặt `ARCHIVE_DIR` đến thư mục CSV nhiều mã đã sắp theo thời gian, đúng quy ước tên của [replayer](src/cryptopipe/ingest/replay.py). Các lệnh sau dùng biến môi trường của terminal thử nghiệm riêng, không dùng lại lake tạm từ demo.

```bash
# Đường Bronze của C4. Lặp trên cấu hình 1 và 2 executor riêng.
crypto job run stream_load --csv "$ARCHIVE_DIR" --partitions 1 3 --speeds 10 50 100 \
  --max-offsets-per-trigger 3000

# Đường OHLCV. Mỗi lần chọn một tốc độ và một số partition.
CRYPTO_CASSANDRA_KEYSPACE="${TEST_KEYSPACE:?}" crypto job run stream_load \
  --ohlcv --csv "$ARCHIVE_DIR" --partitions 3 --speeds 50 --trigger-seconds 1 \
  --max-offsets-per-trigger 3000 --sample-limit 32 --timeout-seconds 120 --poll-ms 250 --metrics

# Ba tập liên tiếp, dùng keyspace trống khác.
CRYPTO_CASSANDRA_KEYSPACE="${BURST_KEYSPACE:?}" crypto job run stream_load \
  --ohlcv --csv "${START_CSV:?}" --burst "${PEAK_CSV:?}" "${RECOVERY_CSV:?}" \
  --partitions 3 --trigger-seconds 1 --max-offsets-per-trigger 240 \
  --sample-limit 100 --timeout-seconds 180
```

- C6 đếm giao dịch Kafka đã xác nhận theo partition, gồm cả partition trống. `hottest_share` là tỷ lệ của partition có nhiều dòng nhất. `local[*]` có thể báo 0 executor riêng vì chạy trong JVM của driver. Dùng `local-cluster` hoặc cụm thật để so số executor.
- C7 phát ba pha 10×, 100×, 10×. Mỗi pha dùng ID duy nhất và không chồng thời gian. `maxOffsetsPerTrigger` giới hạn lượng đọc của mỗi query Kafka theo từng trigger. Không có cơ chế đổi giới hạn động. `offset_drain_s` đo từ lúc hoàn tất phát đến khi quan sát query dedupe đã xử lý đủ offset đích. `overrun_ratio` là tỷ lệ trigger dài hơn chu kỳ, tính trên các query quan sát được.
- C8 đọc trước CSV hợp lệ, duy nhất và tính nến đối chứng độc lập. Trong lượt thật, bộ đo dùng đồng hồ đơn điệu từ lúc gửi giao dịch cuối của từng mẫu đến lần đầu đọc khớp số giao dịch, OHLC, volume, quote volume và VWAP. Chỉ lấy các nến cuối theo giới hạn mẫu. CSV cần giữ nguyên giữa hai lần đọc. Giao dịch trùng hoặc rất muộn có thể dẫn đến timeout vì Spark xử lý khác tập đầu vào sạch.
- Độ trễ có cả thời gian chờ polling, truy vấn Cassandra và tải trên driver. `p50_s`, `p95_s` tính trên mẫu khớp. Đọc kèm `matched`, `expected`, `timeouts`. `p99_s` chỉ có khi đủ 1.000 mẫu khớp. Nếu thiếu offset, lag chưa biết. Nếu `progress_complete=false`, các đỉnh chỉ là cận dưới. `--prefill` chỉ dành cho Bronze.
- `--metrics` trên bài OHLCV dùng chung registry của driver để xuất `crypto_stream_candle_visibility_seconds` và `crypto_stream_candle_timeouts_total`. Lưu JSON stdout vì job ngắn có thể kết thúc giữa hai lượt scrape. Bảng điều khiển của E giữ nguyên.

## Kiểm tra C5 và C9

C5 tạo fixture trong thư mục pytest và chạy được với Spark local. Mỗi provider dùng một tiến trình riêng để tách JVM. Bài thử chèn trade trùng, trade muộn và một trade mới sau khi truy vấn khởi động lại. `restart_s` đo khởi chạy lại query và xử lý phần chờ trong cùng JVM. Bài ngắt driver giữa ghi và commit thuộc C3.

```bash
TZ=UTC make lint test
python -m pytest -s -m integration tests/integration/test_stream_state_store.py -k HDFSBacked
python -m pytest -s -m integration tests/integration/test_stream_state_store.py -k RocksDB
python -m pytest -s -m integration tests/integration/test_stream_spread.py
```

C9 dùng cluster thử riêng vì có ghi vào topic alerts và Cassandra. Query stateful so sánh mức mặc định `MEMORY_AND_DISK_DESER` với `DISK_ONLY`. Đối chứng không cache chỉ chạy trên DataFrame hữu hạn. Thời gian ghi Cassandra bao gồm cả việc tính kết quả lần đầu. Kafka có thể có bản gửi lại, consumer cần loại trùng bằng `alert_id`.

```bash
# Sau khi đã cấu hình môi trường tách biệt theo tests/integration/README.md
python -m pytest -s -m integration tests/integration/test_market_alerts.py tests/integration/test_stream_load.py
CRYPTO_SPEED_TEST_KEYSPACE="${FRESH_TEST_KEYSPACE:?}" python -m pytest -s -m integration tests/integration/test_stream_latency.py
```

## Kết quả trên máy cá nhân ngày 24/12/2026

Code dựa trên `86abb21`. Môi trường dùng Python 3.11.17, Spark 3.5.9, Java 17, Kafka 3.9.1, HDFS 3.3.6 và Cassandra 5.0.6 trong các tiến trình local. Các số dưới đây giúp tái hiện hành vi trên máy thử. Một số lượt chạy cùng lúc với test khác và có chi phí khởi động JVM. Chưa đủ cơ sở để chọn cấu hình cho VM.

### C5 – state do Spark báo và chi phí checkpoint

| Provider | Khóa mới mỗi đợt | State đỉnh, byte | Checkpoint, byte | RSS JVM lớn nhất quan sát, MiB | Thời gian khởi động lại query, giây |
|---|---:|---:|---:|---:|---:|
| Mặc định | 100 | 102.208 | 14.228 | 425,5 | 2,08 |
| RocksDB | 100 | 50.666 | 148.094 | 346,5 | 3,39 |
| Mặc định | 5.000 | 6.180.536 | 205.877 | 391,5 | 2,32 |
| RocksDB | 5.000 | 1.177.851 | 541.849 | 327,6 | 2,45 |

Cả hai provider giữ tối đa 15.000 dòng state ở mức tải lớn và đều cho nến cuối 5.001 giao dịch, giá đóng 110. Bộ đo lấy mẫu RSS của JVM local mỗi 0,5 giây. Chỉ số state do Spark cung cấp không bao gồm toàn bộ RAM của tiến trình. RocksDB có state được báo thấp hơn và checkpoint lớn hơn trong lượt này. Giữ provider mặc định cho tới khi có các lượt đo lặp lại trong cùng điều kiện.

Ở lượt đo bổ sung, đặt `export SPARK_LOCAL_DIRS="$(mktemp -d)"` rồi `export CRYPTO_SPEED_TEST_SCRATCH="$SPARK_LOCAL_DIRS"` trước mỗi lệnh pytest C5. Mỗi provider dùng một thư mục riêng. Bộ đo chỉ quét khi hai biến chỉ cùng thư mục. Dung lượng là tổng kích thước file tại lần lấy mẫu cao nhất của cả JVM local, gồm cả dữ liệu tạm Spark. Bảng dưới tách riêng lượt đo này.

| Provider | Khóa mỗi đợt | Đĩa tạm, byte | GC, ms | Heap cuối lượt, MiB | p95 trigger, ms |
|---|---:|---:|---:|---:|---:|
| Mặc định | 100 | 7.834 | 63 | 179,0 | 2.379 |
| RocksDB | 100 | 138.725 | 64 | 84,2 | 3.348 |
| Mặc định | 5.000 | 81.886 | 54 | 213,1 | 837 |
| RocksDB | 5.000 | 542.608 | 35 | 168,1 | 796 |

Trong bài C3 riêng, tiến trình driver thử nghiệm bị ngắt sau lần ghi Cassandra, trước khi Spark commit. Cả hai provider phục hồi được đúng 6 offset ở Bronze, 4 giao dịch trong nến Cassandra và 1 nến Gold. Thời gian khởi động lại driver và xử lý hết phần chờ là 28,45 giây với provider mặc định và 34,89 giây với RocksDB. Đây là phục hồi tiến trình local. Cassandra ghi lại theo khóa, còn các bản tin Kafka có thể được gửi lại.

Để kiểm tra C3, trên môi trường thử ở trên, dùng `python -m pytest -s -m integration tests/integration/test_exactly_once.py` cho mỗi provider, với thư mục HDFS mới mỗi lần. Cho lượt RocksDB, thêm `--conf spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider` vào `PYSPARK_SUBMIT_ARGS` trước `pyspark-shell`. Không trộn provider trong cùng checkpoint.

### C6 – phân bố tải trên đường Bronze

Chạy 12 cấu hình với 10 mã chia đều và 2 lượt bổ sung ở 50× với BTC chiếm 80%. Dữ liệu mô phỏng được tạo từ `tests/fixtures/archive_trades_sample.csv`. Mỗi lượt có 10.000 dòng. Dùng trigger 1 giây, tối đa 3.000 offset, mỗi executor có 1 core và 560 MiB heap. Cả 14 lượt đều có đủ 10.000 cặp partition và offset riêng biệt, không mất progress trong bộ đệm.

| Số partition | Executor JVM | 10×, dòng/s | 50×, dòng/s | 100×, dòng/s |
|---:|---:|---:|---:|---:|
| 1 | 1 | 1.406 | 1.910 | 1.825 |
| 3 | 1 | 988 | 1.299 | 1.352 |
| 1 | 2 | 1.226 | 1.636 | 1.279 |
| 3 | 2 | 962 | 1.061 | 1.600 |

Tốc độ trên gồm cả thời gian phát và xử lý phần tồn. Với 3 partition, ngay cả khi chia đều cho 10 mã, số dòng lần lượt là 6.000, 2.000 và 2.000. Khi BTC chiếm 80%, số dòng lần lượt là 1.334, 444 và 8.222. Thêm executor giữ nguyên phân bố key. Để xem chi phí từng task, hai lượt bổ sung ở 50× với 3 partition và 1 executor đã bật Spark event log. Mỗi lượt chạy 13 task. Tập chia đều có thời gian task trung vị 120 ms, lớn nhất 1.345 ms, tổng CPU của các task 1.498 ms. Tập lệch có các số tương ứng 87 ms, 2.318 ms và 1.592 ms. Cả hai đều đủ 10.000 dòng và không phát sinh spill. Kết quả chưa tách được ảnh hưởng khởi động JVM và chi phí mở file nên giữ nguyên cách chia partition.

### C6 – theo dõi đến Cassandra

Bốn lượt cùng tốc độ 50×, 3 partition và giới hạn 3.000 offset mỗi trigger. Mỗi lượt có 10.000 giao dịch và 10 nến đối chứng. Tất cả 40 nến đều khớp.

| Tập dữ liệu | Executor | Lag đỉnh quan sát, offset | Chờ dedupe sau khi phát, giây | p95 đọc đúng nến, giây |
|---|---:|---:|---:|---:|
| Chia đều theo mã | 1 | 7.000 | 37,00 | 46,42 |
| BTC chiếm 80% | 1 | 6.478 | 20,74 | 27,97 |
| Chia đều theo mã | 2 | 7.000 | 27,22 | 28,70 |
| BTC chiếm 80% | 2 | 4.004 | 14,50 | 16,98 |

Mỗi tiến trình chạy tập chia đều trước, rồi mới chạy tập lệch tải. JVM đã nóng ở lượt sau và các bài kiểm tra khác trên máy có thể ảnh hưởng kết quả. Với 10 mẫu, p95 theo thứ hạng gần nhất bằng giá trị lớn nhất. Cần đổi thứ tự và lặp các lượt đo để phân biệt tác động của tải lệch, số executor và khởi động JVM.

### C7 – giới hạn đọc Kafka và xử lý phần tồn

Dùng 2.892 giao dịch của 4 mã qua 3 pha 10× → 100× → 10×. Mỗi pha kéo dài khoảng 10,2 giây. Tốc độ thực lần lượt xấp xỉ 24, 236 và 24 dòng/giây. Một executor đọc 3 partition, trong đó 2 partition có dữ liệu, mỗi partition 1.446 dòng. Có 84 nến đối chứng. Dùng `--sample-limit 100` và keyspace mới cho mỗi lượt. Các lượt đo chu kỳ 5 và 10 giây dùng 4 shuffle partition. Một lượt khởi động nhầm với 200 shuffle partition đã được dừng và loại khỏi phép so sánh.

| Trigger, giây | Offset/trigger | Hạn chờ, giây | Nến khớp | Lag đỉnh | Quá chu kỳ | Dedupe, giây | Đủ nến, giây | p95 nến, giây |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100.000 | 65 | 84/84 | 0 | 97,56% | 15,27 | 24,57 | 26,96 |
| 1 | 240 | 65 | 72/84 | 2044 | 100,00% | 64,81 | — | 71,14 |
| 1 | 120 | 65 | 44/84 | 2344 | 100,00% | — | — | 74,26 |
| 1 | 240 | 180 | 84/84 | 1276 | 98,82% | 29,11 | 34,52 | 35,76 |
| 1 | 120 | 180 | 84/84 | 2028 | 99,29% | 95,23 | 101,01 | 101,01 |
| 10 | 100.000 | 90 | 84/84 | 0 | 0,00% | 11,43 | 21,10 | 22,00 |
| 10 | 1.180 | 90 | 84/84 | 812 | 0,00% | 11,60 | 19,39 | 24,28 |
| 10 | 2.360 | 90 | 84/84 | 0 | 0,00% | 11,69 | 20,15 | 25,15 |
| 5 | 1.180 | 90 | 84/84 | 0 | 0,00% | 6,51 | 9,82 | 11,64 |

Dedupe và đủ nến tính từ khi kết thúc gửi. Dấu gạch ngang nghĩa là chưa quan sát đủ dữ liệu trước hạn chờ. p95 tính riêng trên các nến khớp, bắt đầu từ giao dịch cuối của từng nến nên có thể cao hơn hạn chờ sau khi phát. Lag là ảnh chụp lúc Spark báo tiến độ. Tổng số dòng bị loại theo watermark mà các toán tử báo trong 9 lượt là 0.

Ở trigger 1 giây, chỉ mức 100.000 offset khớp đầy đủ trong ba lượt giới hạn chờ 65 giây. Hai lần chạy mới với hạn 180 giây đều đủ 84 nến. Môi trường và trạng thái JVM có thay đổi giữa các lần đo. Kết quả không cho biết lúc nào những nến còn thiếu của lượt đầu sẽ xuất hiện.

Ở chu kỳ 10 giây, 1.180 và 2.360 offset tương đương khoảng 50% và 100% lượng đến trong pha cao. Chu kỳ 5 giây với 1.180 offset có cùng giới hạn lý thuyết 236 offset/giây với chu kỳ 10 giây và 2.360 offset. Cả hai lượt đều khớp đủ 84 nến. p95 ở chu kỳ 5 giây là 11,64 giây và ở chu kỳ 10 giây là 25,15 giây. Từng pha chỉ phủ một đến hai chu kỳ ở các lượt này. Cần chạy pha dài hơn và lặp lại trên tài nguyên ổn định trước khi thay đổi giới hạn mặc định.

### C8 – kiểm tra nến qua nhiều micro-batch

Trong bài tích hợp ba pha với 240 giao dịch trên 4 mã và giới hạn 60 offset, cả 4 nến đều khớp. Mỗi nến có 60 giao dịch. Dedupe đuổi kịp các offset cuối sau 9,81 giây tính từ lúc phát xong. Nến mẫu cuối đọc đúng sau 10,91 giây. Vì vậy chỉ nhìn lag Kafka chưa đủ để xác nhận đầu ra Cassandra. Bốn mẫu quá ít để kết luận về p99.

Một cặp chạy riêng dùng cùng 240 giao dịch. Khi đọc định kỳ, bộ đo gửi 84 truy vấn lấy nến và quan sát query nến xử lý đủ đầu vào sau 9,49 giây. Khi chờ Spark báo đã xử lý đủ 240 dòng mới kiểm tra Cassandra, bộ đo gửi 4 truy vấn và quan sát đủ đầu vào sau 9,61 giây. Mốc thời gian tính từ lúc bắt đầu phát. Mỗi cách chỉ chạy một lần và dùng chung JVM nên chênh lệch 0,12 giây chưa đủ để kết luận về tốc độ. Có thể giảm lượt đọc nếu chỉ cần xác nhận đầu ra cuối cùng.

### C9 – ghi hai đích và phục hồi

Cả hai mức lưu trữ đều tạo đủ ba loại cảnh báo. Mỗi lượt có một batch rỗng và một batch có dữ liệu. Bảng dưới ghi thời gian của batch có dữ liệu trên query stateful, từ khi bắt đầu ghi đến khi cả hai đích hoàn tất.

| Số cảnh báo | Cache | Cassandra, giây | Kafka, giây | Tổng, giây |
|---:|---|---:|---:|---:|
| 3 | Mặc định | 0,250 | 0,039 | 0,289 |
| 3 | DISK_ONLY | 0,262 | 0,034 | 0,297 |
| 203 | Mặc định | 0,338 | 0,079 | 0,417 |
| 203 | DISK_ONLY | 0,740 | 0,070 | 0,810 |

Bài thử mô phỏng lỗi Kafka ngay sau khi ghi Cassandra, rồi ghi lại ba lần trên DataFrame hữu hạn, mỗi lần dùng một chiến lược cache. Consumer nhận thêm 9 bản tin ở tải nhỏ và 609 bản tin ở tải lớn. Cassandra vẫn giữ đúng 3 và 203 ID cùng giá trị tương ứng. Cache được giải phóng cả khi thành công và khi gặp lỗi. Giữ `persist()` mặc định. Cần thêm lượt lặp và tải đại diện trước khi thay đổi.

Lần lặp bật Spark event log cho cả bốn trường hợp không ghi nhận spill ra đĩa hoặc bộ nhớ. Ở batch 203 cảnh báo, Spark ghi nhận bước Kafka đọc 61.616 byte với cache mặc định và 9.484 byte với DISK_ONLY, không có bản ghi shuffle đọc thêm. Số byte khác nhau do cách lưu trữ. Ở lần lặp này, tổng thời gian ghi là 0,367 và 0,298 giây, đảo thứ tự so với bảng trên. Không có mức cache nào thắng nhất quán.

Để ghi event log cho C6 hoặc C9, tạo thư mục trống riêng rồi thêm `--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:///đường/dẫn/tuyệt/đối` vào `PYSPARK_SUBMIT_ARGS` trước `pyspark-shell`. Khi kiểm tra C9, thêm `--conf spark.eventLog.logBlockUpdates.enabled=true`. Dùng các sự kiện JobStart, TaskEnd cùng batch ID để tách hai thao tác ghi.

### C10 – kiểm chứng kết quả

Đã chạy ví dụ CLI bên trên và thu được +25 và −25 bps theo đúng thứ tự phút. Các test kiểm tra hai sàn đến khác micro-batch, dữ liệu thiếu hoặc sai, loại bỏ state cũ và chạy lại cùng checkpoint. Dữ liệu hai sàn trong demo là dữ liệu dựng sẵn.

### Kiểm tra hồi quy

- `TZ=UTC make lint test` đạt lint, định dạng và 410 unit test ở lần chạy toàn bộ. Sau khi bổ sung một unit test cho log hai sàn, đã chạy lại lint và 17 bài liên quan đến streaming và spread, tất cả đều đạt. Hiện có 411 unit test và 18 bài integration. Lượt đầu dùng múi giờ Việt Nam có 1 lỗi ở `test_close_matrix_pivots_to_the_contract_and_unpivots_back` do ngày UTC chuyển về 31/08. Chạy lại riêng bài đó và toàn bộ suite với UTC đều đạt. Không sửa mã batch của nhóm.
- Đã chạy 16 bài integration riêng của Speed Layer gồm 11 bài về đầu ra, cache, tải, watermark, spread, độ trễ, 4 trường hợp state store và 1 bài ngắt driver. Bài ngắt driver còn được chạy lại với RocksDB. Hai bài integration ngoài Speed Layer nằm ngoài lượt kiểm tra này.
- Môi trường đo local và dữ liệu thử không xác nhận kết quả trên Kubernetes, nguồn thị trường trực tiếp, cấu hình bảo mật của nhóm hoặc tốc độ khi tải duy trì lâu. Các cảnh báo deprecation từ PySpark, pandas và pyarrow còn xuất hiện trong log.
