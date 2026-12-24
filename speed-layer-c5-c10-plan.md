# Kế hoạch C5–C10 cho Speed Layer

**Người thực hiện** — Thành viên C · **Nhánh** `speed_layer` · **Mốc triển khai** `86abb21` · Spark 3.5.9, Python 3.11, Java 17.

Mục tiêu là trả lời ba câu hỏi bằng số liệu và một demo chạy được. Sau khi phát giao dịch cuối của một phút, mất bao lâu để đọc được nến đủ dữ liệu từ Cassandra? Khi tăng tải, cấu hình nào giữ được dữ liệu đúng và xử lý hết phần tồn? Từ các nến đã chốt, Spark có ghép được giá hai sàn theo từng phút khi dữ liệu đến lệch thứ tự?

Phần mở rộng sau [C1–C4](milestone-2-plan.md). Xem [hướng dẫn và kết quả local](README-speed-layer.md) cùng [danh sách file thực tế](speed-layer-c5-c10-files.md). Các ô đã đánh dấu thể hiện phần đã kiểm tra trên máy cá nhân. Ô trống có thể đã triển khai một phần và còn cần số liệu hoặc kiểm tra bổ sung. Thời lượng phía dưới là ước tính ban đầu.

## Thứ tự thực hiện

| Đợt | Việc | Dự kiến cho một người | Đầu ra để quyết định bước tiếp |
|---|---|---:|---|
| 1 | [C8](#c8) – Đo độ trễ đến Cassandra | 1,5–2 ngày | Bộ đo dùng lại được, kết quả lần chạy gốc và tỷ lệ mẫu đo được |
| 2 | [C6](#c6) – Phân tải theo partition và executor | 1–1,5 ngày | Cấu hình đủ tải, nhận diện partition lệch tải |
| 3 | [C7](#c7) – Giới hạn đầu vào và xử lý tồn đọng | 1 ngày | Cặp trigger và giới hạn offset đề xuất, thời gian bắt kịp |
| 4 | [C5](#c5) – So sánh hai state store | 1–1,5 ngày | Bảng bộ nhớ, GC, tốc độ, phục hồi và quyết định giữ hay đổi |
| 5 | [C9](#c9) – Cache khi ghi hai nơi | 0,5–1 ngày | Kiểm chứng lợi ích và chi phí của `persist()` trong alerts |
| 6 | [C10](#c10) – Ghép hai luồng nến Binance và Coinbase | 1,5–2 ngày | Job độc lập, kiểm thử, kết quả Parquet và demo |
| 7 | Kiểm tra hồi quy, tổng hợp số liệu và diễn tập | 0,5–1 ngày | Bảng kết quả, giới hạn và kịch bản demo |

**Tổng dự kiến 7–10 ngày công**, chưa tính chờ môi trường đo. C8 → C6 → C7 dùng chung bộ đo. C5 dùng cấu hình cố định sau C7. C9 và C10 có thể làm độc lập bằng fixture khi chưa có dịch vụ. Nếu chỉ có ba ngày, ưu tiên C8 và phần tối thiểu của C6. Nếu cần demo tính năng trước, đưa C10 lên ngay sau C8.

### Phạm vi của C

- Giữ nguyên job ingestion, batch, dashboard của E, hạ tầng A, topic dùng chung, bảng Cassandra và schema trong [contracts](docs/architecture.md). Chỉ dùng các giao diện đã có. Không bổ sung Redis, API, scheduler, load balancer HTTP hay catalog.
- Dùng code trong `src/cryptopipe/jobs/stream*`, transform của C, cấu hình thử nghiệm Spark riêng và test của Speed Layer. Các đường dẫn `jobs/` và `transforms/` dưới đây tính từ `src/cryptopipe/`.
- Đo đến lúc đọc được kết quả từ Cassandra. Giao diện người dùng nằm ngoài phép đo. C10 chỉ xuất dữ liệu thử nghiệm riêng, không ghi vào bảng spread của D hoặc thêm loại cảnh báo mới.
- Mọi đề xuất thay đổi mặc định đi sau kiểm thử. Giữ lệnh chạy C1–C4 và cơ chế phục hồi hiện tại.

## Tình trạng sau triển khai local

- C5 có số liệu state, heap, RSS lấy mẫu của JVM, thời gian GC từ MXBean, dung lượng checkpoint và hai lần ngắt driver theo provider. Đã lặp lại với thư mục Spark tạm riêng để lấy mẫu dung lượng trên đĩa của JVM local.
- C6 đã chạy 12 cấu hình Bronze, thêm 2 lượt lệch tải và 4 lượt đường OHLCV với một hoặc hai executor. Đã đối chiếu số dòng, offset và nến mẫu. Có thêm hai lượt Spark event log để đo CPU và thời gian task ở 50×.
- C7 và C8 dùng bộ đo chung, có giới hạn offset, phát ba pha, phân biệt lag thiếu với 0, đo từ lần gửi cuối đến khi đọc đúng nến. Đã so sánh polling với chỉ kiểm tra cuối lượt. Các lượt trigger 5 và 10 giây chỉ phủ 1–2 chu kỳ mỗi pha. Cần lặp lại với pha dài hơn trước khi chọn thông số cho cụm.
- C9 đã so ba chiến lược trên đầu vào hữu hạn và hai mức cache trên query stateful. Đã kiểm tra retry qua connector thật. Đã thử 3 và 203 cảnh báo, có cả batch rỗng.
- C10 đã chạy demo CLI, kiểm tra watermark, nến thiếu, khôi phục và kết quả hai chiều. Chưa chạy với thị trường trực tiếp. Log mỗi micro-batch ghi phút mới nhất từ lúc query khởi chạy, tên sàn chậm và tên sàn chưa gửi nến.

## Điểm xuất phát đã kiểm tra

| Nguồn | Điều đã biết | Việc còn thiếu |
|---|---|---|
| [Luồng OHLCV](src/cryptopipe/jobs/stream_ohlcv.py) và [manifest](deploy/spark/stream-ohlcv.yaml) | Dedupe 2 phút → Parquet trung gian → OHLCV 1 phút với watermark 30 giây. Trigger 10 giây, tối đa 100.000 offset mỗi trigger đọc Kafka, 4 shuffle partitions, 1 executor | Đo thời gian qua cả hai bước đến Cassandra |
| [C4](src/cryptopipe/jobs/stream_load.py) | Topic tạm, JSON, trigger 1 giây, đo đến HDFS Bronze. Có kiểm tra số dòng và offset riêng biệt | Cần giữ bài C4 làm đối chứng và thêm phép đo đường OHLCV |
| [Alerts](src/cryptopipe/jobs/stream_alerts.py) | Đã gọi `persist()` trước khi ghi Cassandra và Kafka, rồi `unpersist()` trong `finally` | Đo chi phí lưu và tính lại |
| [Progress](src/cryptopipe/jobs/streaming.py) và [metrics](src/cryptopipe/jobs/stream_metrics.py) | Có lag, thời gian trigger, state, số dòng loại và watermark | Chưa đo thời điểm dữ liệu đọc được ở đích |

**Bằng chứng local đã lưu ngoài Git** tại `../speed-layer-evidence-2026-12-20/integration-c33f1f8.json`. Có 5 bài tích hợp đạt trên dịch vụ tách biệt. Ở 10×, 50×, 100×, mỗi lượt ghi đủ 1.000 dòng vào Bronze, chỉ 1 trong 2 partition có dữ liệu, lag đỉnh quan sát lần lượt 175, 600, 600 offset. Khoảng 18,09 giây là thời gian khởi chạy lại và xử lý hết dữ liệu chờ trong bài ngắt driver local. Ma trận 12 lượt ở `../speed-layer-evidence-2026-12-14/load-matrix.csv` dùng dữ liệu mô phỏng. Tách hai bộ kết quả này khỏi số liệu VM và các phép đo mới.

## Quy trình chung cho các phép đo

1. **Cô lập.** Mỗi lượt có `run_id`, topic thử vừa tạo, thư mục lake, checkpoint, Parquet trung gian và đầu ra riêng dưới `LAKE_DEV/c/<run_id>`. Với Cassandra dùng keyspace thử tách biệt có schema sẵn và khóa chưa có dữ liệu. Dừng nếu trỏ vào tài nguyên đang phục vụ nhóm. Dùng `Settings` và `contracts` cho endpoint và tên tài nguyên. Chỉ dọn topic do chính lượt chạy tạo thành công.
2. **Dữ liệu.** Dùng fixture nhỏ để kiểm tra đúng sai. Đo tải bằng cùng tập nhiều mã, cùng khoảng thời gian, thứ tự và dấu kiểm tra file. Tách lượt dữ liệu hợp lệ, duy nhất, đúng thứ tự khỏi lượt có trùng, sai định dạng hoặc muộn. Với replay nhanh giữ thời gian sự kiện gốc, lấy `ingest_ts` khi phát lại. Dịch cả chuỗi sự kiện nhanh về hiện tại có thể làm các giao dịch sau vượt ngưỡng tương lai 5 phút.
3. **So sánh.** Khởi động nóng trước khi đo, tách dữ liệu khởi động khỏi kết quả. Sàng lọc một lượt mỗi cấu hình, chạy lại tối thiểu ba lượt cho cấu hình gốc và ứng viên cuối, đổi thứ tự xen kẽ. Ghi số mẫu, trung vị và khoảng min–max giữa các lượt. Giữ cố định các biến ngoài biến đang thử. Một lượt ngắn chỉ đủ kiểm tra chức năng.
4. **Kiểm tra đúng.** Dùng khóa `(exchange, symbol, trade_id)`, UTC mili giây. Đối chiếu nến với kết quả kỳ vọng tính độc lập từ tập đầu vào nhỏ đã biết. So chính xác khóa và số giao dịch, dùng sai số tương đối và tuyệt đối 1e-8 cho số thực. Khi cần chốt nến, gửi thêm sự kiện đẩy watermark và loại chúng khỏi mẫu đo. Nguồn dừng không tự đóng phút cuối.
5. **Bảo vệ dữ liệu.** Một writer cho mỗi tập checkpoint và đầu ra. Mỗi cấu hình mới có checkpoint mới. Chỉ phục hồi cùng cấu hình trên checkpoint và đầu ra của chính lượt đó. Giữ nguyên thư mục Parquet trung gian. Không chạy thêm driver trùng khóa để tăng tải.
6. **Môi trường.** Chạy local trước. Khi đo trên môi trường chung, theo quy tắc chi phí trong bản local `docs/cloud-cost-rules.md` và [hướng dẫn kiểm thử](tests/integration/README.md). Không bật VM, tăng tài nguyên tính phí hay tác động job đang chạy. Phân biệt rõ local, local-cluster và Kubernetes.

<a id="c8"></a>

## C8 — Đo độ trễ từ lúc phát giao dịch đến khi đọc được nến trong Cassandra

**Câu hỏi.** Khi lag Kafka về 0, nến đã đọc được từ Cassandra chưa? Hai query chạy nối tiếp qua Parquet nên thời gian một trigger chưa trả lời được câu hỏi này.

**Điểm sửa** — `jobs/stream_load.py`, `jobs/stream_latency.py`, `jobs/stream_ohlcv.py`, `jobs/stream_metrics.py`, `jobs/streaming.py`. Thêm `tests/unit/jobs/test_stream_latency.py` và `tests/integration/test_stream_latency.py`.

- [x] **C8.1** Giữ chế độ Bronze mặc định. Thêm chế độ thử OHLCV dùng chung logic `stream_ohlcv`. Tách hàm khởi chạy query để bộ đo truyền topic tạm và nhận các query đang chạy. Giữ mặc định topic theo contract của job thật. Với topic tạm do replayer phát JSON, đặt định dạng JSON riêng cho lượt đo như C4. Dừng toàn bộ query của lượt đo trong `finally`.
- [x] **C8.2** Chọn trước một số khóa nến `(exchange, symbol, window_start)` có tập giao dịch biết trước. Ghi thời điểm phát giao dịch cuối cùng cần cho từng nến. Dùng cùng đồng hồ đơn điệu của bộ đo, ghi mốc ngay trước khi gọi producer và đọc Cassandra đồng thời trong lúc phát. Dùng monotonic clock cho thời lượng, giữ UTC cho khóa và log. Poll theo đúng khóa Cassandra gồm cả `day` UTC, ví dụ mỗi 250 ms, giới hạn số khóa theo dõi và timeout 120 giây sau khi phát xong.
- [x] **C8.3** Chỉ tính là đọc được khi số giao dịch và OHLCV khớp giá trị kỳ vọng. Ghi lần đầu khớp. Độ trễ quan sát = thời điểm đọc đúng − thời điểm gửi giao dịch cuối của nến. Đây là độ trễ cập nhật nến, có cả sai số polling. Không dùng ngày giao dịch lịch sử hoặc thời điểm chốt Gold làm mốc. Nếu đo thêm `latest_price`, dùng mẫu riêng cho giá cuối của từng khóa để tránh tính các giá trung gian đã bị ghi đè là mất dữ liệu.
- [x] **C8.4** Thu progress liên tục theo `query.id, batchId`, xử lý batch idle và tránh ghi hai lần. Ghi thời gian trigger, số hàng, state và lag từng partition. Các query có batch ID độc lập. Chỉ dùng đồng hồ ở cùng tiến trình cho phép trừ thời gian. Không cộng các p95 của từng query để suy ra p95 toàn luồng.
- [x] **C8.5** Xuất mẫu thô và tỷ lệ khớp vào file. Nếu bật metrics cho driver đo, dùng histogram `crypto_stream_candle_visibility_seconds` và bộ đếm timeout trên registry hiện có. Không dùng trade ID, batch ID hoặc run ID làm nhãn. Giữ một endpoint trên driver. Lỗi xuất metric không làm hỏng job.
- [x] **C8.6** Test đồng hồ giả, nến chỉ cập nhật một phần, timeout, đọc lại cùng kết quả, offset thiếu và lỗi metrics. Chạy tích hợp với một nến nhận dữ liệu qua hai micro-batch. Đo đối chứng có và không polling để phát hiện ảnh hưởng của bộ đo.

**Nghiệm thu.** Fixture sạch khớp 100% mẫu, ca cố ý thiếu hiện timeout. Báo cáo `matched/expected`, số timeout, tần suất đọc, p50/p95 và số mẫu. Chỉ dùng p99 để kết luận khi có đủ mẫu, đề xuất ít nhất 1.000 quan sát. Khi thiếu mẫu, ghi rõ giới hạn. Tách độ trễ cập nhật khỏi throughput gồm thời gian xử lý phần tồn.

<a id="c6"></a>

## C6 — Phân tải Kafka và Spark executors

**Câu hỏi.** Điểm nghẽn nằm ở phân bố symbol, số tác vụ đọc Kafka hay năng lực xử lý sau shuffle?

**Điểm sửa dự kiến** — `jobs/stream_load.py`, `tests/integration/test_stream_load.py`, thêm `tests/unit/jobs/test_stream_load.py`. Dùng bộ đo C8 cho cấu hình đã chọn.

- [x] **C6.1** Giữ key là symbol. Tạo hai bộ tải cùng số dòng và tốc độ phát. Bộ thứ nhất phân bổ gần đều trên nhiều mã, bộ thứ hai để BTC chiếm khoảng 80%. Ghi phân bố thật từ callback Kafka theo partition, kể cả partition rỗng. Không đổi số partition của `raw.trades` dùng chung.
- [x] **C6.2** Chạy C4 với 1 và 3 partition × 1 và 2 executor × 10×, 50×, 100×, tổng 12 cấu hình. Dùng executor JVM riêng như [hướng dẫn C4](tests/integration/README.md). Giữ cùng CPU và RAM mỗi executor. Ghi cả tổng tài nguyên. Chỉ thử 6 partition hoặc 3 executor khi còn tài nguyên sẵn có và có dấu hiệu nghẽn.
- [x] **C6.3** Chọn cấu hình gốc và một ứng viên, chạy lại cả hai ở cùng tốc độ với hai bộ tải trên đường OHLCV → Cassandra. Giữ trigger, giới hạn offset và số shuffle partition cố định giữa hai cấu hình. Tách kết quả Bronze khỏi OHLCV.
- [x] **C6.4** Tính tỷ trọng partition nóng nhất = số dòng lớn nhất trên một partition / tổng dòng. Ghi thêm số partition hoạt động, thời gian task lớn nhất và trung vị, executor thực tế, CPU, lag đỉnh, tốc độ phát thực, tốc độ xử lý gồm thời gian chờ và p95 C8. Chỉ thêm thử nghiệm `minPartitions` riêng nếu task đọc Kafka bị lệch rõ rệt. Tùy chọn này chỉ gợi ý chia việc đọc.
- [x] **C6.5** Test trường hợp một mã rơi vào một partition duy nhất, nhiều mã trùng partition, thiếu progress và sai số lượng offset. Kiểm tra số executor thực tế thay vì suy từ tham số.

**Nghiệm thu.** Bronze có đủ cặp partition/offset duy nhất bằng số dòng gửi thành công. Các nến mẫu đạt kiểm tra C8. Có ít nhất một lượt thật sự dùng nhiều partition. Nếu chỉ một partition có dữ liệu, ghi là ca lệch tải. Chọn cấu hình ít tài nguyên nhất đáp ứng tải mục tiêu đã thử. Nếu chưa tìm được giới hạn, nêu tốc độ lớn nhất đã kiểm tra.

<a id="c7"></a>

## C7 — Giới hạn tốc độ đọc và phục hồi sau đợt tải cao

**Câu hỏi.** Khi đầu vào tăng đột ngột, giới hạn nào giúp tránh batch kéo dài mà vẫn xử lý hết phần tồn?

**Điểm sửa dự kiến** — `jobs/streaming.py`, `jobs/stream_load.py`, `tests/unit/jobs/test_streaming.py`, `tests/integration/test_stream_load.py`.

- [x] **C7.1** Dùng `--max-offsets-per-trigger` và `--trigger` đã có. Kiểm tra giá trị dương và log cấu hình thực. Đây là giới hạn tĩnh theo từng query Kafka. Không thêm vòng tự thay đổi cấu hình hoặc bật lại driver giữa đợt tải.
- [x] **C7.2** Dùng cấu hình C6 cố định. Phát ba pha 10× → 100× → 10×, rồi dừng gửi để đo thời gian xử lý hết. Chuẩn bị các lát dữ liệu liên tiếp có ID riêng, thời gian sự kiện tăng liên tục. Mỗi pha duy trì tối thiểu 10 chu kỳ trigger dự kiến. Ghi tốc độ dòng/giây thực tế từng pha.
- [x] **C7.3** Giữ trigger 10 giây, so giới hạn 100.000 với 50% và 100% lượng dữ liệu đến trung bình trong 10 giây ở pha tải cao, làm tròn tối thiểu 1 và bỏ cấu hình trùng. Sau đó so trigger 5 và 10 giây với cùng số offset tối đa mỗi giây theo lý thuyết. Đo lại vì trigger có thể chạy quá lịch.
- [x] **C7.4** Ghi tỷ lệ batch vượt chu kỳ, lag đỉnh, số dòng bị loại theo watermark, thời gian từ lúc dừng gửi tới khi đạt offset cuối của mọi partition và thời gian tới khi nến mẫu cuối khớp. Phân biệt lag không xác định với 0. Không giới hạn tùy tiện các file Parquet phía sau dedupe vì có thể làm thay đổi thứ tự sự kiện.
- [x] **C7.5** Test cap nhỏ phải chia thành nhiều batch, cap không hợp lệ, nguồn idle rồi có dữ liệu, kết thúc khi còn backlog và timeout có kiểm soát.

**Nghiệm thu.** Có đồ thị lag theo ba pha, bảng p95, thời gian bắt kịp và kết quả đối chiếu. Trong các lượt khớp dữ liệu và xử lý hết trước timeout, ưu tiên cấu hình có p95 thấp nhất tại tải thường rồi so thời gian xử lý tồn. Nếu cả ba cap đều chưa giới hạn được đầu vào, ghi rõ và điều chỉnh tập thử trước khi kết luận.

<a id="c5"></a>

## C5 — So sánh state store mặc định và RocksDB

**Câu hỏi.** Khi số khóa đang giữ tăng, RocksDB có giảm áp lực GC và giữ độ trễ ổn định trong cùng ngân sách bộ nhớ không?

**Điểm sửa dự kiến** — Cấu hình thử riêng khi submit Spark, `jobs/streaming.py` nếu thiếu số liệu, thêm `tests/integration/test_stream_state_store.py`. Tận dụng kịch bản [phục hồi C3](tests/integration/test_exactly_once.py).

- [x] **C5.1** Chạy hai Spark application tách biệt. A giữ provider mặc định. B đặt `spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider`. Kiểm tra cấu hình hiệu lực lúc khởi động. Giữ nguyên giới hạn bộ nhớ tổng, số executor, shuffle partitions, trigger, watermark và dữ liệu.
- [x] **C5.2** Bắt đầu với dedupe của OHLCV vì mỗi giao dịch có một khóa. Phát hai tập có tốc độ khóa mới thấp và cao, kéo dài qua nhiều chu kỳ watermark 2 phút. Thêm trùng xuyên micro-batch và một nhóm đến muộn có chủ đích. Ghi riêng số khóa thực tế theo batch. Nếu đủ thời gian, lặp lại với `stream_alerts`.
- [x] **C5.3** Thu `numRowsTotal`, `memoryUsedBytes`, p95 trigger, GC, heap, RSS của executor, dung lượng ổ cục bộ, dung lượng checkpoint và thời gian phục hồi. Lấy GC từ JVM MXBean, Spark UI hoặc event log, RSS từ tiến trình hoặc container. Không xem chỉ số bộ nhớ state của Spark là toàn bộ bộ nhớ RocksDB. Chỉ so sánh các trường đo được trên cả hai phía.
- [x] **C5.4** Với mỗi provider, dừng và khôi phục driver thử từ đúng checkpoint cũ của provider đó. Chèn lại cùng một trade trong thời hạn dedupe rồi thêm một trade mới. Xác nhận tổng nến, giá cuối và số giao dịch sau phục hồi. Với bài ngắt giữa ghi và commit, giữ quy trình C3 tách biệt.
- [x] **C5.5** Kiểm tra bộ chạy từ chối ghép checkpoint cũ với provider hoặc số shuffle partitions mới. Không đổi mặc định nếu chưa có phương án chuyển dữ liệu và phục hồi.

**Nghiệm thu.** Có bảng 2 provider × 2 mức tải, kết quả dữ liệu và phục hồi tương đương trên đầu vào kiểm soát. Chỉ đề xuất đổi provider nếu có lợi ích lặp lại được về GC hoặc độ trễ trong giới hạn RSS, đĩa và thời gian phục hồi chấp nhận được. Khi chênh lệch nhỏ hơn dao động giữa các lượt, giữ cấu hình gốc.

<a id="c9"></a>

## C9 — Đo chi phí cache khi ghi cảnh báo ra hai đích

**Câu hỏi.** `persist()` hiện tại tiết kiệm bao nhiêu thời gian khi cùng một tập cảnh báo được ghi vào Cassandra và Kafka?

**Điểm sửa dự kiến** — `jobs/stream_alerts.py`, `tests/unit/jobs/test_stream_alerts.py`, `tests/integration/test_market_alerts.py`. Giữ mọi biến thể thử nghiệm trong bộ đo.

- [x] **C9.1** Dùng cùng chuỗi đầu vào đã dedupe tạo được cả ba loại cảnh báo. Đo riêng trường hợp ít cảnh báo và trường hợp nhiều cảnh báo. Ghi số dòng cảnh báo thật, gồm cả batch rỗng.
- [x] **C9.2** Chạy đối chứng trên DataFrame hữu hạn có cùng phép biến đổi và hai thao tác ghi. So không cache, `persist()` hiện tại và `DISK_ONLY`. Giữ thứ tự ghi và phân vùng giống nhau. Dùng hai đích thử tách biệt. Không thêm `count()` vào riêng một phương án. Đây là phép đo chi phí ghi và tính lại trên đầu vào hữu hạn.
- [x] **C9.3** Trên query stateful thật, so `persist()` hiện tại với `DISK_ONLY` trong `foreachBatch`. Luôn giải phóng trong `finally`, kể cả khi đích thứ hai lỗi. Không bỏ cache trên query stateful đang chạy của nhóm. Dùng Spark event log để kiểm tra số lần đọc hoặc tính lại, spill và thời gian từ lúc bắt đầu ghi đến khi cả hai đích hoàn tất.
- [x] **C9.4** Test Kafka lỗi sau khi Cassandra đã ghi, sau đó retry. So tập `alert_id` và nội dung hai đích. Báo cáo số bản tin Kafka trùng riêng vì Kafka có thể giao lại. Xác nhận không tồn tại cache dư sau thành công hoặc thất bại.

**Nghiệm thu.** Hai đích có cùng tập cảnh báo kỳ vọng sau loại trùng. Bảng ghi rõ thời gian ghi từng đích, tổng thời gian, số cảnh báo, bộ nhớ và spill. Tách kết quả DataFrame hữu hạn khỏi kết quả streaming. Nếu hầu hết batch rỗng, chưa đủ căn cứ đổi cách cache.

<a id="c10"></a>

## C10 — Stream–stream join giữa Binance và Coinbase

**Sản phẩm demo.** Mỗi phút đã chốt có đủ hai sàn, hiển thị chênh lệch VWAP có dấu theo symbol. Dữ liệu đầu vào là nến từ `stream_ohlcv`. Độ trễ bao gồm chờ chốt nến và trigger đọc tiếp theo. Phép đo này không đại diện cho spread tức thời ở sổ lệnh.

**File mới dự kiến** — `transforms/stream_spread.py`, `jobs/stream_spread.py`, `tests/unit/transforms/test_stream_spread.py`, `tests/unit/jobs/test_stream_spread.py`, `tests/integration/test_stream_spread.py`. Đăng ký job C trong [registry](src/cryptopipe/jobs/__init__.py) theo quy ước repo.

```text
stream_ohlcv → Gold OHLCV 1m đã chốt, chỉ đọc
                  ├─ stream Binance  ─┐
                  └─ stream Coinbase ─┴─ inner join theo symbol và phút UTC
                                         └─ Parquet thử nghiệm của C
```

- [x] **C10.1** Tạo hai nguồn `readStream` riêng từ đường dẫn `contracts.LAKE_GOLD_OHLCV_1M` và schema `contracts.OHLCV_1M_SCHEMA`. Mỗi nguồn lọc một sàn, đổi tên cột thời gian và giá trước khi đặt watermark. Chỉ nhận phút bắt đầu đúng biên UTC, VWAP hữu hạn và dương. Kiểm tra tính duy nhất của khóa nến đầu vào bằng fixture và đối chiếu sau chạy.
- [x] **C10.2** Đặt watermark ban đầu 2 phút trên từng `window_start` đã đổi tên. Inner join theo cùng symbol và điều kiện `b_minute <= c_minute AND c_minute < b_minute + INTERVAL 1 MINUTE`. Vì hai vế đều nằm trên biên phút nên chỉ ghép đúng cùng phút. Dùng append mode. Kiểm tra kế hoạch thực thi có điều kiện loại state cũ ở cả hai phía và đo số hàng bị dọn khi watermark tiến.
- [x] **C10.3** Tính `spread_bps = 10000 × (coinbase_vwap - binance_vwap) / binance_vwap`, cùng chiều với [phép tính trong repo](src/cryptopipe/jobs/batch_analytics.py#L227-L249). Ví dụ Binance 100 và Coinbase 100,25 cho +25 bps. Coinbase USD được ánh xạ gần đúng sang USDT theo contract. Chỉ diễn giải là chênh lệch quan sát.
- [x] **C10.4** Kết quả gồm `symbol, minute_utc, binance_vwap, coinbase_vwap, spread_bps`. Khi đọc kết quả, có thể lọc `abs(spread_bps) >= 25` để demo. Job giữ cả các dòng dưới ngưỡng. Ghi append vào `LAKE_DEV/c/<run_id>/spread_preview`, checkpoint riêng `stream_spread/join` dưới root của lượt đó. Không ghi vào `gold/spread_1m`, Kafka alerts hoặc Cassandra.
- [x] **C10.5** Hỗ trợ chạy local một lượt và liên tục bằng helper của C. Ghi state rows, watermark, số hàng bị dọn, phút gần nhất quan sát được của mỗi sàn. Khi một sàn ngừng gửi, watermark chung có thể đứng yên. Báo nguồn chậm, không điền giá 0, không đổi chính sách watermark để ép tiến.
- [x] **C10.6** Kiểm thử đúng giá trị và đúng hành vi nhiều batch theo bảng dưới. Kiểm tra lại kết quả sau khởi động lại cùng checkpoint. Tách bài kiểm thử lấy dữ liệu từ nến dựng sẵn và bài đi trọn đường `stream_ohlcv → stream_spread`.

| Dữ liệu kiểm thử | Kỳ vọng |
|---|---|
| Cùng mã, cùng phút, 100 và 100,25 | Một dòng +25 bps, kiểm tra cả biên ngưỡng |
| Cùng mã, cùng phút, 100 và 99,75 | Một dòng −25 bps |
| Hai phút sát nhau, khác mã, BNB chỉ ở Binance hoặc VWAP lỗi | Không ghép sai, không sinh số vô hạn |
| Coinbase đến trước, Binance đến ở micro-batch tiếp theo trong watermark | Ghép đúng một lần |
| Một sàn tạm dừng rồi tiếp tục | Không tạo giá giả, quan sát state được dọn khi cả hai watermark tiến |
| Hai nguồn đã tiến xa, state phút cũ đã bị dọn, sau đó có nến rất muộn | Không ghép lại với state đã dọn, ghi nhận số liệu thực tế |
| Khởi động lại với cùng file và checkpoint, rồi thêm một phút mới | Dòng cũ không nhân đôi, phút mới có đúng một kết quả |

**Nghiệm thu.** Trên fixture có đủ hai sàn, tập khóa kết quả bằng giao hai tập khóa hợp lệ trong giới hạn thời gian, sai số số thực theo quy ước chung. Có bằng chứng state được dọn và job phục hồi được. Nếu dữ liệu thật chỉ có Binance, ghi rõ demo hai sàn dùng fixture.

## Bàn giao và demo

### Chạy kiểm tra

Các lệnh dưới đây đã có trong repo. Chạy từ thư mục gốc Git, với môi trường Python 3.11 và Java 17. Các test tích hợp phải dùng dịch vụ thử theo [README](tests/integration/README.md).

```bash
TZ=UTC make lint test
.venv/bin/python -m pytest -q tests/unit/jobs/test_streaming.py tests/unit/jobs/test_stream_metrics.py tests/unit/jobs/test_stream_alerts.py
```

Sau khi triển khai, chạy thêm các test mới theo từng mục. Chạy lại C1–C4 gồm `test_speed_layer.py`, `test_market_alerts.py`, `test_exactly_once.py`, `test_watermarks.py` và `test_stream_load.py` với marker integration. Bài kiểm tra thiếu dịch vụ ghi là chưa chạy. Không gộp kết quả từ hai commit hoặc hai môi trường vào một lượt đo.

### Sản phẩm sau mỗi đợt

- [x] Lưu bên ngoài Git trong `../speed-layer-evidence-<ngày>/<run_id>/` các file cấu hình đã loại bí mật, dữ liệu đo thô, kết quả đối chiếu, log và ảnh Spark UI nếu có. Ghi commit, môi trường, tập dữ liệu, cách chạy và số lần lặp.
- [x] Lập `runs.csv` một dòng mỗi lượt. Các cột tối thiểu gồm mã lượt, mục C, cấu hình, tốc độ phát thực, partition đang có dữ liệu, executor thực, số dòng gửi và khớp, lag đỉnh, p95, số mẫu, timeout, thời gian xử lý tồn, bộ nhớ đỉnh và trạng thái. Dùng ô trống kèm lý do cho chỉ số thiếu.
- [x] Ghi phát hiện đã đo vào journal streaming hoặc scaling theo quy ước nhóm. Phân biệt kết quả local với kết quả VM. Nếu không thấy cải thiện, ghi rõ cấu hình nên giữ và lý do.
- [ ] Chia thay đổi thành từng phần có thể review độc lập theo thứ tự C8, C6, C7, C5, C9, C10. Mỗi phần nêu lệnh tái hiện, số liệu đối chứng, giới hạn và cách quay lại cấu hình cũ.

### Kịch bản demo 5 phút

| Thời lượng | Thao tác | Điều cần chỉ ra |
|---|---|---|
| 0–1 phút | Mở sơ đồ đường dữ liệu, phát một nhóm giao dịch có kết quả biết trước | Thời điểm bắt đầu đo và lúc nến đủ dữ liệu trong Cassandra |
| 1–2 phút | Cho xem biểu đồ ba pha tải đã đo | Partition nóng, lag, p95 và thời gian bắt kịp |
| 2–3 phút | Mở bảng so sánh state store và cache | Cấu hình đã chọn, chi phí bộ nhớ và bằng chứng phục hồi |
| 3–4 phút | Đưa hai nến cùng phút vào hai micro-batch, sau đó thêm một phút thiếu sàn | Một dòng spread đúng dấu, không ghép sai phút |
| 4–5 phút | Khởi động lại job demo hoặc mở log phục hồi đã ghi | Cùng checkpoint, số dòng trước và sau, giới hạn của kết quả |

### Tài liệu kỹ thuật

- [Spark 3.5.9 Structured Streaming](https://spark.apache.org/docs/3.5.9/structured-streaming-programming-guide.html) — state store, checkpoint, stream–stream join, watermark và ghi nhiều đích bằng `foreachBatch`.
- [Spark 3.5.9 Kafka Integration](https://spark.apache.org/docs/3.5.9/structured-streaming-kafka-integration.html) — giới hạn offset theo trigger và tùy chọn chia partition khi đọc.
- [Luồng dữ liệu và quy tắc phục hồi của C](README-speed-layer.md) · [Cách chạy market, alerts và metrics](deploy/spark/README.md) · [Bộ kiểm thử tích hợp hiện tại](tests/integration/README.md).
