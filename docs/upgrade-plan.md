# Kế hoạch nâng cấp: Iceberg, Airflow, Trino, Redis, frontend mới

Bắt đầu 2026-12-25, nhánh `scheduler`. Dành cho người phát triển và review dự án. Kiến trúc hiện tại xem ở
[architecture.md](architecture.md); file này chỉ mô tả phần thay đổi.

## Trạng thái

| Giai đoạn | Nội dung | Trạng thái |
|---|---|---|
| 0 | Nền tảng: Spark và Trino đọc chung bảng Iceberg trên HDFS | xong |
| 1 | Chuyển bronze, silver, gold sang Iceberg | xong |
| 2 | Airflow điều phối backfill và batch | xong, trừ lần nạp đủ 30 ngày trades |
| 3 | Bảo trì bảng, đo hiệu năng Trino | xong |
| 4 | API (FastAPI) và Redis | xong |
| 5 | Frontend (Next.js) | xong |
| 6 | Tùy chọn: nhiều VM với k3s | chưa làm |

## Quyết định đang áp dụng

Bốn điểm đầu là giả định hợp lý để bắt đầu, chưa được chốt chính thức. Đổi lúc nào thì sửa bảng này.

| Vấn đề | Chọn | Lý do |
|---|---|---|
| Chạy ở đâu | Máy hiện tại, cụm `kind` | Còn khoảng 48 GB RAM. VM 31 GB của nhóm đã dùng khoảng 21 GB |
| Cách làm việc | Nhánh riêng, `main` luôn demo được | `contracts.py` yêu cầu owner duyệt khi đổi contract |
| Frontend | Next.js + FastAPI | Giao diện live nhiều biểu đồ vượt quá khả năng của Streamlit |
| Người dùng | Chưa có đăng nhập, watchlist lưu trên trình duyệt | Thu gọn phạm vi bản đầu |
| Catalog Iceberg | Hive Metastore đang có | Không thêm service. Spark và Trino đều hỗ trợ |
| Ai được ghi | Chỉ Spark ghi, Trino chỉ đọc | Một nơi ghi thì dễ tìm lỗi |
| Streaming | Không đưa vào Airflow | Chạy liên tục, Spark Operator đã tự khởi động lại |

## Kiến trúc đích

```mermaid
flowchart LR
  EX[Binance / Coinbase] --> K[(Kafka)]
  ARC[Binance archive] --> BR
  K --> SB[stream_bronze] --> BR[(bronze)]
  K --> SO[stream_ohlcv / market / alerts] --> CA[(Cassandra)]
  subgraph ICE["Iceberg trên HDFS, catalog = Hive Metastore"]
    BR --> SI[(silver)] --> GO[(gold)]
  end
  AF[Airflow] -. điều phối .-> ICE
  ICE --> TR[Trino]
  CA --> API[FastAPI]
  TR --> API
  K -- giá live --> API
  API <--> RE[(Redis)]
  API --> FE[Next.js]
```

## GĐ 0: Nền tảng

- Iceberg 1.10.2 cho Spark 3.5 / Scala 2.12, ghim trong `docker/spark/jars.txt`. Cần Java 11 trở lên (image dùng 17).
- Catalog `lake` trong `conf/spark-defaults.conf`, kiểu `hive`, warehouse `/lake/warehouse`.
- Trino 484 trong namespace `query`: một pod vừa coordinator vừa worker, giới hạn 4 GiB, chỉ đọc
  ([deploy/trino](../deploy/trino)). Có thêm catalog `cassandra`.
- `make deploy` giờ cập nhật cả ConfigMap `spark-defaults`. Trước đây chỉ `cluster-up` làm việc này, nên sửa
  `spark-defaults.conf` rồi deploy lại không có tác dụng.

**Xong khi:** `bash deploy/trino/check.sh` cho kết quả Spark và Trino giống nhau.

## GĐ 1: Chuyển sang Iceberg

**Cách làm.** Mọi thao tác đọc và ghi bảng đi qua `src/cryptopipe/common/lake.py`. Job chỉ gọi tên bảng theo contract.
`CRYPTO_LAKE_FORMAT` chọn nơi lưu: `parquet` (mặc định cho test và chạy local) hoặc `iceberg` (cụm).

| Nhóm | Bảng | Nằm ở |
|---|---|---|
| Bronze | trades, klines, archive_trades, archive_klines | `lake.bronze.*` |
| Silver | trades, klines | `lake.silver.*` |
| Gold | 10 bảng trong `contracts.GOLD_TABLES` | `lake.gold.*` |
| Thống kê | daily_stats, return_distribution, autocorrelation, rolling_beta | `lake.gold.*` |
| Giữ nguyên file thường | CSV gốc, quarantine, checkpoint, model, `gold/ohlcv_1m` và phần trung gian của `stream_ohlcv` | như cũ |

`gold/ohlcv_1m` giữ Parquet vì `stream_market` đọc nó như nguồn file streaming.

**Các điểm thiết kế**
- Mọi bảng chia partition theo `date` (kiểu DATE). Bronze trước đây chia thêm theo `hour`, nay bỏ để giảm file nhỏ.
- Bộ lọc ngày so sánh trực tiếp với kiểu DATE. Viết `CAST(date AS string)` thì Iceberg không loại được file nào.
- Ghi lại theo ngày là một commit duy nhất, người đọc không bao giờ thấy trạng thái ghi dở.
- `--lake-root` khác mặc định thì luôn dùng Parquet ở đó, nên chạy thử không đụng vào bảng chung.
- `stream_bronze` dùng checkpoint mới (`stream_bronze_iceberg`) và đọc lại từ đầu Kafka. Kafka giữ 7 ngày, nên cụm nào
  có dữ liệu live cũ hơn thì phải chép bronze Parquet cũ sang trước khi chuyển.

**Xong khi**
1. Toàn bộ unit test pass, gồm test so Iceberg với Parquet.
2. Trên cụm: 3 ngày dữ liệu thật nạp vào cả hai định dạng cho ra silver giống nhau.
3. Trên cụm: gold, stats, ML, graph chạy hết trên Iceberg.

**Kết quả đo**

| Phép đo (3 ngày trades thật, 39.064.241 dòng) | Parquet | Iceberg |
|---|---|---|
| Nạp bronze | 255 s | 255 s |
| Dựng silver | 504 s | 466 s |
| Dung lượng silver | 128 MB | 131 MB |

- So từng dòng (dấu vân tay theo dòng, bỏ hai cột thời điểm nạp): cả 4 bảng bronze và silver giống hệt nhau
  ([kết quả](../results/upgrade/iceberg-vs-parquet.txt)). Nạp lại một lần nữa không làm đổi số dòng.
- Bản Iceberg đầu tiên chậm hơn 50% và to gấp 1,7 lần. Ba nguyên nhân: quá ít task đọc, một lần shuffle thừa khi ghi, và
  thứ tự sắp xếp thiếu `trade_id`. Đã sửa trong `lake.py`.

**Quay lại Parquet:** đặt `CRYPTO_LAKE_FORMAT: parquet` trong `deploy/common/cryptopipe-env.yaml` và
`deploy/spark/stream-config.yaml`, apply lại, khởi động lại `stream-bronze`. Bronze Parquet cũ vẫn còn, stream sẽ đọc
tiếp từ offset cũ của nó.

## GĐ 2: Airflow

**Cài đặt:** Airflow 3 qua Helm, namespace `airflow`, `LocalExecutor`, Postgres riêng (không dùng chung với Hive). DAG
đóng gói trong image để version của DAG luôn khớp với code. Airflow gửi `SparkApplication` cho Spark Operator sẵn có.

| DAG | Lịch | Các bước |
|---|---|---|
| `backfill` | thủ công: loại dữ liệu, symbol, từ ngày, đến ngày | trades chia lô 3 ngày, klines chia lô 6 tháng; mỗi lô: tải → bronze → silver → kiểm tra; cuối cùng gold một lần |
| `silver_hourly` | phút 20 mỗi giờ | silver (2 ngày gần nhất) → kiểm tra chất lượng |
| `gold_nightly` | 00:30 UTC | silver hôm qua → kiểm tra → gold → stats, ML, graph |
| `iceberg_maintenance` | 03:00 UTC | gộp file → xóa snapshot cũ → dọn file mồ côi (hằng tuần) |

**Quy tắc**
- Pool `spark_heavy` giới hạn số job nặng chạy cùng lúc (mặc định 1). Backfill và job hằng giờ dùng chung pool, nên
  không bao giờ cùng ghi một ngày.
- Tắt 5 `ScheduledSparkApplication` trong cùng lần deploy bật Airflow, để không job nào chạy hai lần. Giữ file YAML làm
  đường lùi (`WITH_AIRFLOW=0`).
- Kiểm tra chất lượng chạy bằng Trino và làm DAG dừng lại: số dòng bằng 0, trùng khóa, thiếu symbol, thiếu nến 1 phút.
- `coingecko` và `fear-greed` giữ là CronJob: nhỏ, độc lập, không ai phụ thuộc theo thứ tự.

**Xong khi**
1. Backfill 30 ngày trades và 2 năm klines bằng một lần bấm. 
   **Đạt một phần.** 2 năm klines (12/2024–11/2026, 10 coin) chạy hết 4 lô. Trades mới thử từng ngày: một ngày 9,3 triệu
   dòng mất khoảng 8 phút, tức 30 ngày cần chừng 3–4 giờ.
2. Chạy lại một lô không làm đổi số dòng. 
   **Đạt.** Trades ngày 2026-12-24 chạy hai lần, đều 9.266.675 dòng và không trùng.
3. Cố ý làm hỏng silver thì gold không chạy và có cảnh báo. 
   **Đạt.** Chèn một nến trùng vào `silver.klines`: bước kiểm tra báo lỗi, gold, stats, ML, graph đều không chạy, cảnh
   báo `CryptoDagFailed` nổ sau khoảng 1 phút. Khôi phục bảng bằng rollback snapshot.

## GĐ 3: Bảo trì bảng và Trino

- Gộp file bronze: stream commit mỗi phút, tức tới 1.440 file mỗi ngày cho một topic.
- Xóa snapshot cũ hơn 7 ngày. Bảng do `stream_bronze` ghi giữ tối thiểu 100 snapshot để stream vẫn nhận ra batch đã
  commit, các bảng khác giữ 5.
- Bộ 6 query chuẩn (nến theo khung giờ, quét silver theo symbol, tương quan, top movers…), đo trước và sau khi gộp.
- Chỉ thêm worker Trino nếu số đo cho thấy cần.

**Xong khi:** có bảng đo trước/sau trong `results/`, và API đọc được gold qua Trino. **Đạt:** [số đo](../results/upgrade/trino-bench.md),
đo bằng [bench.py](../deploy/trino/bench.py).

- 6 query phục vụ app mất 0,1–0,6 giây (trung vị), nên chưa cần thêm worker.
- Gộp 71 file thành 1 làm query đếm nhanh khoảng 2,5 lần (185 → 76 ms).
- Query phải đọc hết nội dung JSON lại **chậm hơn** (0,5 → 1,2 giây): file gộp chỉ 11 MB nên Trino đọc bằng một luồng,
  thay vì nhiều luồng trên 71 file. Bảng bronze nay dùng row group 32 MB để ngày nhiều dữ liệu vẫn đọc song song được;
  chưa đo lại trên một ngày live đầy đủ.

## GĐ 4: API và Redis

| Endpoint | Nguồn | Cache Redis |
|---|---|---|
| `GET /market/overview` | Cassandra, CoinGecko | 5 giây |
| `GET /candles/{symbol}?interval=1m..1d` | Cassandra cho hôm nay, Trino cho lịch sử | hôm nay 5 giây, quá khứ 1 giờ |
| `GET /analytics/{correlations,spread,clusters}` | Trino | tới lần chạy gold kế tiếp |
| `GET /signals` | Cassandra | 10 giây |
| `GET /whales` (thêm sau) | Trino (`silver.trades`), lệnh mới nhất từ Redis | lịch sử 5 phút, lệnh mới nhất không cache |
| `WS /live` | Kafka → Redis pub/sub | không |

- Redis chỉ là cache, đặt `maxmemory` 256 MB và tự xóa key cũ, không lưu xuống đĩa.
- Một tiến trình đọc `raw.trades` từ Kafka và đẩy giá mới nhất lên Redis tối đa 4 lần mỗi giây cho mỗi symbol.
- Ghép batch với realtime tại 00:00 UTC, dùng lại quy tắc `merge_candles` đang có.

**Xong khi:** API có test, tắt Redis thì app vẫn trả kết quả đúng, và p95 của `/market/overview` dưới 100 ms khi có cache.

**Đạt.** p95 khi có cache: overview 19 ms, candles 14 ms. Khi tắt Redis: mọi request vẫn trả 200, p95 là 96 ms và 195 ms,
giá live chuyển sang hỏi định kỳ rồi tự trở lại khi Redis chạy lại. Giá trên trình duyệt trễ khoảng 0,3 giây so với sàn
(trung vị). Cách chạy: [deploy/api/README.md](../deploy/api/README.md).

## GĐ 5: Frontend

Next.js, TypeScript, TradingView Lightweight Charts (giấy phép yêu cầu ghi nguồn TradingView trên trang).

| Trang | Nội dung |
|---|---|
| Tổng quan | Bảng giá live, % thay đổi, vốn hóa, Fear & Greed, top movers |
| Chi tiết coin | Nến live nhiều khung giờ, volume, RSI, SMA/EMA, Bollinger |
| Phân tích | Ma trận tương quan, chênh giá Binance–Coinbase, phân cụm |
| Tín hiệu | Alerts, dự đoán ML **kèm độ chính xác trong quá khứ** |

Làm song song được từ khi chốt API ở GĐ 4, dùng dữ liệu mẫu trong `tests/fixtures/gold`. Streamlit giữ đến khi app mới
đủ tính năng.

**Xong khi:** cả 4 trang chạy trên dữ liệu thật, dùng được trên điện thoại, và mất kết nối live thì giao diện báo rõ.

**Đạt**, kiểm tra bằng trình duyệt tự động: 4 trang ở khổ máy tính và điện thoại, nền sáng và tối, không lỗi console,
không tràn ngang; kéo biểu đồ về quá khứ thì lịch sử nạp tiếp; ngắt mạng thì hiện "Offline", có mạng lại thì tự nối. Trang
được xuất tĩnh và phục vụ bằng nginx, nên trên cụm không có server Node. Cách chạy: [web/README.md](../web/README.md).

## GĐ 6 (tùy chọn): nhiều VM

`kind` không chạy qua nhiều máy, nên cần k3s, một registry và storage theo node. Tổng RAM không giảm, chỉ chia ra: tối
thiểu 3 VM × 16 GB. NameNode và Cassandra hiện có một bản, nên mất đúng VM đó thì hệ thống vẫn dừng.

## Ngân sách RAM (ước tính)

| Thành phần | GB |
|---|---|
| Trino | 4 |
| Airflow và Postgres | 3–4 |
| Redis, API, frontend | 1,5 |
| Một job batch nặng | 4–8 |

## Hạn chế đã biết

- **`SECURE=1` chưa hỗ trợ phần mới.** Quyền HDFS, NetworkPolicy và tài khoản cho Trino, Iceberg, Airflow, API và app
  web chưa viết. Các script cài đặt tự bỏ qua khi bật `SECURE=1`; khi đó cần đặt `CRYPTO_LAKE_FORMAT=parquet`.
- **`stream_bronze` nay phụ thuộc Hive Metastore.** Metastore dừng thì stream dừng ghi, nhưng không mất dữ liệu vì Kafka
  giữ 7 ngày. Ba stream còn lại không bị ảnh hưởng.
- **`silver.trades_bucketed`** (bảng Hive cho thí nghiệm bucketing) vẫn được ghi song song, tốn gấp đôi thời gian và chỗ
  cho silver trades. Cân nhắc bỏ khỏi job hằng giờ ở GĐ 2.
- **Trino, API và app web không có đăng nhập**, nên chỉ mở trong cụm hoặc qua port-forward.
- **Giờ mà cụm tắt thì biểu đồ bị trống** cho tới hôm sau, khi archive của Binance có dữ liệu ngày đó. Lấp bằng DAG
  `backfill` với `kind=klines`.
- **Mô hình ML chưa hữu ích.** Độ chính xác 49–53%, chỉ hơn cách đoán đơn giản ở 4 trên 10 coin. App hiển thị rõ điều
  này. Huấn luyện mất khoảng 27 phút mỗi đêm và giữ pool, nên `silver_hourly` trong lúc đó phải chờ.
- **Lịch sử chỉ có Binance.** Nến Coinbase và chênh giá chỉ có từ lúc cụm bắt đầu chạy.
