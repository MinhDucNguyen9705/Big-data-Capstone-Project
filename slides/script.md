# Script thuyết trình: crypto-stream-lake

Tổng thời lượng dự kiến: khoảng 11–12 phút (10 slide). Thuật ngữ kỹ thuật giữ nguyên tiếng Anh như trên slide.

> Ghi chú (2026-12-23): script này viết cho buổi checkpoint (2026-12-14); số liệu ở slide 2–9 là số liệu lúc đó.
> Trạng thái và số liệu cuối cùng: `results/final-report.txt`, `results/final-checklist.txt` và bảng trạng thái
> trong `docs/architecture.md` mục 7. Slide 10 đã được cập nhật phần sau checkpoint.

---

## Slide 1. Title (~20 giây)

Xin chào thầy/cô và các bạn. Nhóm em xin trình bày đồ án Big Data với tên **crypto-stream-lake**: một pipeline
dữ liệu thị trường crypto xây dựng theo **kiến trúc Lambda**, phục vụ cả dữ liệu thời gian thực lẫn dữ liệu lịch sử.
Nhóm gồm 5 thành viên: Đức, Uy, Khang, Kiên và Chi. Các công nghệ chính là Kafka, Spark Structured Streaming,
HDFS, Cassandra, chạy trên Kubernetes và hiển thị bằng Grafana.

---

## Slide 2. Problem (~1 phút 15 giây)

Đầu tiên là bài toán. Thị trường crypto giao dịch **24/7**, trên rất nhiều sàn, và mỗi sàn có API, định dạng dữ
liệu riêng.

Người dùng dữ liệu này thường hỏi hai loại câu hỏi rất khác nhau:

- Loại thứ nhất: **"Bây giờ đang diễn ra gì?"**: giá mới nhất, nến 1 phút, cần độ trễ tính bằng **giây**.
- Loại thứ hai: **"Đã diễn ra những gì?"**: lịch sử đầy đủ, sạch, để phân tích và làm machine learning.

Thách thức là một hệ thống phải trả lời được cả hai, và phải **đúng**: không mất trade, không trùng lặp, và xử lý
được dữ liệu đến muộn.

Bên phải là 3V của bài toán. **Volume**: riêng BTC trên Binance đã khoảng 2,7 triệu trade mỗi ngày; mục tiêu của
nhóm là 30 ngày trade cho 10 đồng coin cộng 2 năm nến 1 phút. **Velocity**: dữ liệu đến liên tục qua WebSocket,
riêng BTC trung bình khoảng 30 trade mỗi giây và có những đợt cao hơn nhiều. **Variety**: JSON từ WebSocket với hai
schema khác nhau, JSON từ REST API, và file CSV nén, trong đó đơn vị thời gian còn đổi từ mili giây sang micro giây
từ năm 2025.

---

## Slide 3. Data sources (~1 phút)

Đây là năm nguồn dữ liệu của hệ thống.

Hai nguồn **streaming** là WebSocket của Binance và Coinbase: lấy từng trade và nến 1 phút đã đóng, đẩy vào topic
`raw.trades` và `raw.klines`. Hai nguồn **REST** được poll định kỳ: CoinGecko cho metadata của tài sản như vốn hoá,
thứ hạng; và chỉ số Fear & Greed cho tâm lý thị trường theo ngày. Nguồn cuối cùng là **archive của Binance**: file
CSV nén chứa nhiều năm lịch sử trade và nến, được kiểm tra checksum SHA256 rồi nạp thẳng vào HDFS.

Nhóm theo dõi **10 cặp coin** so với USDT. Vì mỗi sàn đặt tên khác nhau, ví dụ Binance là `BTCUSDT`, Coinbase là
`BTC-USD`, nên tất cả được quy về một **canonical symbol** chung là `BTC-USDT`.

Hai quyết định quan trọng ở tầng dữ liệu: thứ nhất là **data contract**: mỗi loại message có đúng một model
pydantic, và chính model đó được chuyển thành schema của Spark, nên Python và Spark không bao giờ lệch nhau. Thứ
hai, timestamp được **chuẩn hoá ngay tại biên** về mili giây UTC, nhận diện đơn vị dựa vào độ lớn của giá trị.

---

## Slide 4. Architecture: Lambda (~1 phút 30 giây)

Đây là kiến trúc tổng thể, theo mô hình **Lambda**, đi từ trái sang phải.

Bên trái là các nguồn. Dữ liệu streaming và REST đều đi qua **Kafka** trước. Kafka đóng vai trò bộ đệm bền vững,
tách rời phần thu thập khỏi phần xử lý.

Từ Kafka, dữ liệu rẽ thành hai nhánh:

- **Speed layer** (màu cam): job `stream_ohlcv` dùng Spark Structured Streaming, tính nến 1 phút gần như tức thời
  và ghi vào **Cassandra**.
- **Batch layer** (màu xanh): job `stream_bronze` ghi nguyên vẹn mọi bản ghi Kafka xuống **HDFS** dưới dạng
  Parquet. Song song, `batch_load_archive` nạp dữ liệu lịch sử từ archive Binance vào cùng lake. Sau đó
  `batch_silver` chạy mỗi giờ để làm sạch dữ liệu.

Cuối cùng là **serving layer**: Cassandra phục vụ truy vấn độ trễ thấp, Grafana hiển thị dashboard. Mũi tên nét
đứt là batch views từ HDFS sang Cassandra, đây là phần nhóm sẽ làm tiếp.

Vì sao chọn Lambda mà không phải Kappa? Vì batch layer có thể **tính lại mọi thứ** từ dữ liệu gốc bất biến cộng
thêm nhiều năm lịch sử từ archive, điều mà việc replay một stream Kafka không làm được với chi phí thấp.

---

## Slide 5. Ingestion with Kafka (~1 phút 15 giây)

Đi sâu vào phần thu thập dữ liệu.

Các **producer** viết bằng Python asyncio, giữ kết nối WebSocket lâu dài, tự kết nối lại khi rớt mạng và lấp
khoảng trống bằng REST API. Mỗi message đều được kiểm tra bằng model pydantic; message lỗi **không bị bỏ đi âm thầm**
mà được đưa vào topic `dlq.ingest`, tức dead-letter queue, kèm lý do lỗi.

Producer bật chế độ **idempotent** với `acks=all`: nếu producer gửi lại một batch do retry, broker sẽ tự loại bỏ
bản trùng.

Nhóm cũng viết công cụ **replay** để phát lại dữ liệu archive vào Kafka nhanh gấp N lần thời gian thực. Công cụ
dùng **k-way merge** trên các file CSV đã sắp xếp nên RAM chỉ cần O(k) dòng; khi chạy dry-run đạt khoảng 240 nghìn
message mỗi giây.

Bên phải là các topic. Key của message là canonical symbol, nên mọi trade của cùng một coin vào cùng partition và
giữ đúng thứ tự. `raw.trades` có 12 partition để song song hoá; hai topic tham chiếu dùng **log compaction** để chỉ
giữ giá trị mới nhất cho mỗi key.

---

## Slide 6. Speed layer (~1 phút 30 giây)

Tiếp theo là speed layer, dùng **Spark Structured Streaming**, chạy micro-batch mỗi 10 giây.

Job `stream_ohlcv` làm bốn bước. Một: parse và validate, dòng lỗi vào thư mục quarantine. Hai: **loại trùng** theo
khoá nghiệp vụ gồm sàn, symbol và trade id, dùng `dropDuplicatesWithinWatermark` với watermark 2 phút, nhờ đó state
không phình ra vô hạn. Ba: gom trade vào **cửa sổ 1 phút theo event time**, với **watermark 30 giây**, để tính
open, high, low, close, volume và VWAP. Bốn: dùng `foreachBatch` để **upsert** vào Cassandra theo primary key.

Bên phải là cách nhóm đảm bảo đúng khi có lỗi. Nhờ checkpoint cộng upsert, nếu một micro-batch bị chạy lại thì nó
chỉ ghi đè đúng những dòng cũ, nên kết quả là **effectively-once**. Giá open và close được chọn theo event time, nên
trade đến không theo thứ tự trong cùng cửa sổ cũng không sao. Bảng giá mới nhất được ghi với **write timestamp bằng
event time**, nên một giá cũ đến muộn không bao giờ ghi đè được giá mới hơn. Cuối cùng, state được lưu bằng
**RocksDB** để không chiếm heap của JVM.

---

## Slide 7. Batch layer (~1 phút 30 giây)

Batch layer được tổ chức theo **medallion architecture** trên HDFS.

**Bronze** là master dataset: dữ liệu gốc, bất biến, không bao giờ bị lọc hay sửa. Điểm hay là dữ liệu từ stream
và từ archive được lưu với **cùng một schema**, kèm thông tin lineage là topic, partition, offset, nên mỗi con số ở
silver đều lần ngược được về đúng message hoặc dòng CSV đã sinh ra nó.

**Silver** là dữ liệu đã có kiểu, đã kiểm tra và đã loại trùng, được build lại mỗi giờ bằng
`ScheduledSparkApplication`. Vì stream và archive chứa cùng các trade của Binance, silver dùng `dropDuplicates` trên
trade id để xoá phần chồng lấn. Dòng lỗi vào **quarantine** kèm lý do. **Gold**, các bảng tổng hợp, là bước tiếp
theo.

Một số kỹ thuật đảm bảo độ tin cậy. **Idempotent**: dùng dynamic partition overwrite và partition theo ngày của
**event time**, nên chạy lại bao nhiêu lần cũng cho cùng kết quả, không nhân đôi dữ liệu. **Late data**: batch không
dùng watermark, nên silver chứa mọi trade đến muộn và là nguồn sự thật cho lịch sử. Còn khi tải archive: kiểm tra
checksum, retry với exponential backoff, ghi file tạm rồi rename để đảm bảo nguyên tử, và có thể tiếp tục khi bị
ngắt giữa chừng.

---

## Slide 8. Storage and performance techniques (~1 phút 15 giây)

Slide này tổng hợp các kỹ thuật lưu trữ và tối ưu hiệu năng.

- **Parquet dạng cột** với nén zstd: 391,7 MB CSV trade chỉ còn **51,6 MB** ở silver, tức tỉ lệ khoảng 13%.
- **Partition pruning**: dữ liệu chia thư mục theo ngày kiểu Hive, truy vấn một ngày chỉ đọc đúng một thư mục.
- **Sắp xếp trong file và data skipping**: mỗi ngày một file, sắp theo symbol và thời gian. Parquet lưu min/max cho
  từng row group, nên khi lọc theo symbol, reader bỏ qua được những row group không liên quan. Một file mỗi ngày
  cũng tránh vấn đề quá nhiều file nhỏ trên HDFS NameNode.
- **Bucketing**: bảng `trades_bucketed` chia 16 bucket theo symbol, nên khi join theo symbol, Spark không cần
  shuffle.
- **Tuning Spark**: bật Adaptive Query Execution, Kryo serializer, và chỉ cache DataFrame nhỏ nhất được dùng lại.
  Việc này sửa được lỗi out-of-memory khi xử lý 5,3 triệu dòng.
- Cuối cùng, **Cassandra** được thiết kế theo kiểu **query-first**: partition key là symbol và ngày, sắp xếp mới
  nhất trước, nên "lấy N nến gần nhất" chỉ là đọc một lát cắt liên tục. Dữ liệu nóng có TTL 30 ngày, lịch sử dài
  hạn nằm ở HDFS.

---

## Slide 9. Deployment and operations (~1 phút)

Về triển khai, toàn bộ hệ thống chạy khai báo trên **Kubernetes**; ở máy local nhóm dùng kind với một control plane
và hai worker.

Mỗi thành phần dùng operator hoặc tài nguyên phù hợp: **Strimzi** quản lý Kafka ở chế độ KRaft, topic khai báo
bằng YAML; **HDFS** gồm một NameNode và hai DataNode dạng StatefulSet; **spark-operator** chạy các job streaming
dưới dạng `SparkApplication` và job batch theo lịch mỗi giờ; Cassandra cũng là StatefulSet, schema được tạo bằng
một Job.

Về vận hành: **Prometheus** thu metric từ producer, Kafka Exporter để theo dõi consumer lag, và metric của Spark;
dashboard Grafana được quản lý dưới dạng code. Spark History Server đọc event log từ HDFS.

Về kiểm thử: logic xử lý được viết thành các hàm thuần DataFrame vào, DataFrame ra, nên test được bằng Spark local
mà không cần Kafka hay HDFS. Hiện có **157 test** pass trong CI. Cả cluster dựng được bằng ba lệnh make.

---

## Slide 10. Results and next steps (~1 phút)

Cuối cùng là kết quả. Nhóm đã chạy pipeline với dữ liệu thật của Binance: **5,3 triệu trade** BTC trong 2 ngày đi
qua bronze rồi silver mà **không mất dòng nào**; **175.680 nến 1 phút** cho BTC và ETH trong 2 tháng, đủ 1.440 nến
mỗi ngày; dữ liệu silver chỉ bằng **13%** dung lượng CSV gốc; và job `batch_silver` chạy xong trong khoảng **147
giây** trên laptop với heap 1 GB.

Tóm lại, nhóm đã xây dựng một pipeline Lambda end-to-end, từ Kafka qua Spark streaming và batch, xuống HDFS và
Cassandra, lên Grafana; và pipeline vẫn đúng khi có retry, replay hay dữ liệu đến muộn, nhờ idempotency, dedupe,
watermark và quarantine.

Sau checkpoint, các hướng phát triển đã được hoàn thành: bảng gold với chỉ báo kỹ thuật, pivot và multi-join (đọc
dữ liệu tham chiếu từ Kafka), batch views trong Cassandra, Hive Metastore với bảng bucketed; cảnh báo stateful, top
movers, MLlib (GBT, KMeans), GraphFrames và ứng dụng Streamlit. Hệ thống chạy trên VM GCP với `PROFILE=local-ha`
(Kafka 3 broker RF 3, HDFS 3 DataNode, replication 3). Một số kết quả đo: rebuild silver 30 ngày (364,6 triệu
trade) trong 4.196 giây; HPA của Streamlit tăng từ 1 lên 4 replica trong 63 giây khi có tải; 6 bài kiểm thử lỗi
đều phục hồi mà không mất dữ liệu (broker Kafka down: 0 trên 360.000 message bị mất); và một lần dựng cluster mới với
`SECURE=1` qua 19/19 smoke test và 25/25 kiểm tra bảo mật. Hiện có **389 test** pass. Phần còn lại: chưa triển
khai lên managed cloud cluster (vẫn là kind trên một VM).

Phần trình bày của nhóm em đến đây là kết thúc. Cảm ơn thầy/cô và các bạn đã lắng nghe, nhóm em sẵn sàng nhận câu
hỏi.
