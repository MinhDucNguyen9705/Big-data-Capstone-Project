# Báo cáo: Batch layer và dữ liệu (thành viên D)

> Ghi chú (2026-12-23): báo cáo này ghi lại công việc tới ngày 2026-12-15. `docs/journal/` và `docs/contracts.md`
> chưa bao giờ được đưa vào repo; tóm tắt contract nằm ở `docs/architecture.md` mục 6. Số liệu dữ liệu hiện tại:
> `docs/data.md`.

Branch: `batchdata_update2` (tạo từ `main` mới nhất `2201bc0`, đã có PR #1–#4 của A, B, D, C) · Đợt 1:
commit `e7f0a56 batch and data` (PR #3) · Task: **A4** (download + replay), **A6** (`batch_load_archive`,
`batch_silver`, manifest deploy), **A8** (`profile`, `make data-download`, `docs/data.md`, chạy backfill trên cluster)

Tóm tắt: toàn bộ stub của D đã được code xong, giữ nguyên chữ ký đã đóng băng và các contract (`contracts.py`,
schemas, `symbols.yaml`, `schema.cql` không bị sửa). `make lint test` xanh: **110 passed, 9 skipped**. 9 skip
còn lại là stub của B, C, E. Riêng phần D có **44 test**, không còn test nào bị skip. Pipeline đã được chạy
thật với dữ liệu Binance: **5.325.712 trades** BTCUSDT (2 ngày) và **175.680 nến 1m** (BTC, ETH, 2 tháng), qua
đủ bronze → silver → profile trên máy local.

Mục lục:
0. Cập nhật đợt 2 (sau khi `main` có code của cả nhóm)
1. Vị trí trong kiến trúc tổng quan
2. Luồng dữ liệu từ input đến output (theo một dòng dữ liệu thật)
3. Các công cụ của D và cách chúng hoạt động
4. Các kỹ thuật Data Engineering được dùng và cách chúng hoạt động
5. Công cụ hỗ trợ phát triển và kiểm thử
6. Danh sách file
7. Kết quả tự kiểm thử
8. Lỗi phát hiện trong lúc tự test
9. Việc còn lại và điểm cần phối hợp

---

## 0. Cập nhật đợt 2 (2026-10-24, sau `git pull` code của cả nhóm)

Sau khi `main` merge xong phần của A (platform), B (ingestion), C (speed layer) và D, mình đã đọc lại toàn bộ thay
đổi, chạy lại test, rồi làm tiếp phần D trên branch `batchdata_update2`.

### 0.1 Kiểm tra code vừa pull

| Kiểm tra | Kết quả |
|---|---|
| Code nguồn của D có bị ai sửa không | Không: mọi file của D giống commit `e7f0a56` |
| Transform mới của C (luật `unknown_fields`, `unsupported_schema_version`, `invalid_timestamp`; `parse_trades` giữ cột lineage) | Tương thích: JSON archive của D có đúng các trường `Trade`, các test của D vẫn xanh |
| `make lint` | **Đỏ**: `tests/unit/jobs/test_jobs_local.py` còn `import pytest` không dùng (mọi skip đã gỡ) |
| `make test` | **Treo > 10 phút**: `test_stub_commands_exit_2_with_owner` bị merge đưa trở lại, coi mọi lệnh là stub; `ingest binance --dry-run` giờ mở WebSocket thật và không bao giờ dừng (chi tiết: `docs/journal/integration.md`, không có trong repo) |
| Xung đột `quarantine/trades` (đã dự báo ở đợt 1) | **Có thật**: `stream_ohlcv` của C ghi thư mục này bằng *streaming file sink* (`_spark_metadata`); `batch_silver` ghi đè vào đó sẽ làm reader thiếu file hoặc lỗi |
| A để lại chỗ cho D | `deploy/spark/batch-*.yaml` thuộc D, `make deploy WITH_JOBS=1` tự apply; có template `deploy/spark/examples/` |

### 0.2 Đã làm thêm

| # | Việc | File |
|---|---|---|
| 1 | Sửa test treo/đỏ: thay test stub lỗi thời bằng 1 test offline cho cơ chế "stub → exit 2"; bỏ import thừa | `tests/unit/test_cli.py`, `tests/unit/jobs/test_jobs_local.py` |
| 2 | **Giải quyết xung đột quarantine**: thêm contract `quarantine/archive_trades` (D ghi) và `raw/archive` (vùng đặt CSV gốc trong lake). Đây là thay đổi **chỉ bổ sung**, không sửa đường dẫn cũ | `src/cryptopipe/contracts.py`, `docs/contracts.md`, `deploy/hdfs/base/lake-dirs.generated.txt` (sinh lại bằng script của A) |
| 3 | `batch_silver`: dòng lỗi archive → `quarantine/archive_trades`; dòng lỗi từ stream chỉ đếm (C đã quarantine bằng cùng luật); **guard** từ chối ghi vào bất kỳ thư mục nào có `_spark_metadata`; thêm `--recent-days N` cho lịch chạy | `src/cryptopipe/jobs/batch_silver.py` |
| 4 | `batch_load_archive` và `profile` mặc định đọc `raw/archive` trong lake (không cần `--input`/`--raw` trên cluster); tách `build_parser()` để test được tham số | `batch_load_archive.py`, `profile.py` |
| 5 | **Manifest deploy cho cluster** (theo template của A): `batch-silver` chạy mỗi giờ; các job backfill chạy tay: tải archive vào HDFS, nạp bronze, rebuild silver, profile | `deploy/spark/batch-silver.yaml`, `deploy/spark/backfill/*` |
| 6 | Test cho manifest (job tồn tại, tham số parse được, đúng template của A, warehouse trên HDFS, Job tải dữ liệu gọi đúng CLI) | `tests/unit/jobs/test_batch_manifests.py` |
| 7 | **Integration test của D** (raw CSV trong lake → bronze → silver → profile trên file system thật; chạy được với `hdfs://` hoặc `file://`) | `tests/integration/test_batch_layer.py` |
| 8 | Tài liệu: `docs/data.md` (đường dẫn mới, runbook cluster), journal integration, README này | |

### 0.3 Kết quả kiểm tra đợt 2

| Lệnh | Kết quả |
|---|---|
| `make lint` | pass |
| `make test` | **157 passed, 2 deselected** trong 49 s (2 = integration test của C và D, cần cluster) |
| Test của D | **60 unit test** + 1 integration test |
| `CRYPTO_BATCH_TEST_LAKE_ROOT=file://... pytest -m integration tests/integration/test_batch_layer.py` | **1 passed** (lake `file://`; trên HDFS thật: chờ cluster) |
| `python deploy/hdfs/gen_lake_dirs.py --check` | khớp `contracts.py` (thêm `/lake/raw/archive`, `/lake/quarantine/archive_trades`) |
| `make fixtures-check`, `crypto demo local` | khớp seed; 60 candles |
| Chạy lại `batch_silver --kind trades` trên 5.325.712 trade thật với luật mới của C | **0 dòng bị loại nhầm, 0 trùng, 5.325.712 dòng silver**, nhưng mất **328 s** (đợt 1: 146,6 s cho cả trades + klines + bảng bucketed) |

**Lưu ý hiệu năng cho C:** sau khi pull, `batch_silver` chậm hơn khoảng 2 lần trên cùng dữ liệu và cùng máy.
Nghi vấn là các luật mới của C phải duyệt JSON của từng dòng (`json_object_keys(raw)` cho `unknown_fields`, cột
`_corrupt_record` khi parse). Mình **chưa đo tách riêng** từng nguyên nhân: cần đo bằng `explain()` và so sánh
có/không có từng luật trước khi kết luận.

### 0.4 Luồng sau đợt 2 (trên cluster)

```mermaid
flowchart LR
  BV[data.binance.vision] -->|"Job archive-download<br/>(cryptopipe-ingest → apache/hadoop)"| RAW[(lake raw/archive)]
  RAW -->|"load-archive.yaml<br/>batch_load_archive"| BA[(bronze/archive_*)]
  K[[Kafka]] -->|"stream_bronze (C)"| BS[(bronze/trades, klines)]
  K -->|"stream_ohlcv (C)"| QS[(quarantine/trades<br/>streaming sink, C)]
  BA --> S{{"batch_silver<br/>batch-silver.yaml: mỗi giờ, --recent-days 2<br/>silver-rebuild.yaml: toàn bộ"}}
  BS --> S
  S --> SIL[(silver/trades, silver/klines<br/>silver.trades_bucketed trên HDFS)]
  S --> QA[(quarantine/archive_trades<br/>quarantine/klines)]
  SIL -->|profile.yaml| P[(_profile + docs/data.md)]
```

Cách chạy từng bước trên cluster: [deploy/spark/backfill/README.md](deploy/spark/backfill/README.md).

### 0.5 Cần nhóm duyệt khi mở PR

* **Contract (A, B, C, D, E):** thêm `LAKE_QUARANTINE_ARCHIVE_TRADES = "quarantine/archive_trades"` và
  `LAKE_RAW_ARCHIVE = "raw/archive"`; ghi rõ `quarantine/trades` chỉ do `stream_ohlcv` (C) ghi. Không sửa hay xoá
  đường dẫn cũ nào.
* **A:** file sinh tự động `lake-dirs.generated.txt` (chạy lại bằng script của A); `test_cli.py` (file chung).
* **C:** `test_jobs_local.py` (file chung C/D, chỉ bỏ import thừa); xác nhận `stream_ohlcv` quarantine mọi dòng
  lỗi của `raw.trades`, vì batch không ghi lại các dòng đó nữa.
* **B:** test stub cũ của `ingest binance/fear-greed` đã được bỏ (đang làm treo `make test` của cả nhóm).

---

## 1. Vị trí trong kiến trúc tổng quan (giữ nguyên)

Phần D nằm trong ô **Batch layer** và nhánh **Binance archive → replayer** của sơ đồ tổng quan. Không thay
đổi tầng nào khác. Archive vào hệ thống theo hai đường: replay qua Kafka như dữ liệu live, hoặc nạp thẳng vào
HDFS bronze. Sau đó cả hai cùng đi qua silver, nơi dedupe với dữ liệu stream của C.

```mermaid
flowchart TB
  subgraph Sources
    BWS[Binance WS] ~~~ CWS[Coinbase WS] ~~~ ARC[Binance archive<br/>historical CSV] ~~~ CG[CoinGecko] ~~~ FG[Fear & Greed]
  end
  ARC -->|"crypto backfill download (D)<br/>SHA256, resumable"| RAW[(raw CSV<br/>local / HDFS)]
  RAW -->|"crypto replay (D)<br/>N x real time"| ING
  BWS --> ING[Ingestion: Python producers - B]
  CWS --> ING
  CG --> ING
  FG --> ING
  ING --> KAFKA[[Kafka: raw.trades · raw.klines · ref.* · alerts · dlq]]
  KAFKA --> SPEED[Speed layer - C<br/>Structured Streaming]
  KAFKA -->|stream_bronze - C| BRZ
  subgraph BATCH[Batch layer - D]
    RAW -->|batch_load_archive| BRZ[(HDFS bronze<br/>trades · klines · archive_*)]
    BRZ -->|batch_silver| SIL[(silver/trades · silver/klines<br/>silver.trades_bucketed 16 buckets)]
    BRZ -.->|invalid| QUA[(quarantine/*)]
    SIL -->|profile| PRO[(_profile + docs/data.md)]
    SIL -.->|B2: gold, MLlib, GraphFrames| GOLD[(gold)]
  end
  SPEED --> CASS[(Cassandra serving - E)]
  GOLD -.-> CASS
  CASS --> GRAF[Grafana] & ST[Streamlit]
```

Đường nét đứt là phần sau checkpoint (Part B), chưa làm trong đợt này.

---

## 2. Luồng dữ liệu từ input đến output

### 2.1 Toàn cảnh

```mermaid
flowchart LR
  IN["INPUT<br/>data.binance.vision<br/>*.zip + *.zip.CHECKSUM"]
  IN -->|"① crypto backfill download"| CSV["data/archive/&lt;kind&gt;/&lt;SYM&gt;/*.csv<br/>(CSV gốc, không header)"]
  CSV -->|"② crypto replay"| KAF[["Kafka raw.trades<br/>(JSON Trade, key = symbol)<br/>+ dlq.ingest"]]
  CSV -->|"③ batch_load_archive"| BRZ["bronze/archive_trades<br/>bronze/archive_klines<br/>(Parquet, partition date)"]
  KAF -.->|"stream_bronze (C)"| BRS["bronze/trades, bronze/klines<br/>(Parquet, partition date/hour)"]
  BRZ -->|"④ batch_silver"| SIL["OUTPUT silver/trades, silver/klines<br/>silver.trades_bucketed"]
  BRS -->|"④ batch_silver"| SIL
  BRZ -->|"④ dòng lỗi"| Q["OUTPUT quarantine/archive_trades<br/>quarantine/klines (+ reason)"]
  SIL -->|"⑤ profile"| P["OUTPUT _profile/*.csv<br/>+ bảng Markdown → docs/data.md"]
```

| Bước | Công cụ | Input | Output | Chạy lại có an toàn? |
|---|---|---|---|---|
| ① | `crypto backfill download` | URL trên data.binance.vision | CSV gốc trong `data/archive` (hoặc HDFS) | Có: bỏ qua file đã verify |
| ② | `crypto replay` | CSV gốc | message `Trade` trong Kafka `raw.trades` | Gửi lại message; silver dedupe sau |
| ③ | `crypto job run batch_load_archive` | CSV gốc | Parquet `bronze/archive_*` | Có: ghi đè đúng các partition ngày |
| ④ | `crypto job run batch_silver` | bronze stream + archive | `silver/*`, `quarantine/*`, bảng bucketed | Có: ghi đè đúng các partition ngày |
| ⑤ | `crypto job run profile` | toàn bộ lake + CSV gốc | `_profile/*.csv` + Markdown | Có: ghi đè báo cáo |

### 2.2 Theo chân một trade thật qua từng bước

Ví dụ là trade đầu tiên của ngày 2025-09-01 trong file BTCUSDT, lấy từ lần chạy thật.

**Input: file trên data.binance.vision**

```
https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2025-09-01.zip           (22 MB)
https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2025-09-01.zip.CHECKSUM
  → 2b9630959e3443ec0895f0015ad95ce767810c384cb28d2533239708ac96857f  BTCUSDT-trades-2025-09-01.zip
```

**① Sau download:** `data/archive/trades/BTCUSDT/BTCUSDT-trades-2025-09-01.csv` (210 MB, 2.729.384 dòng). Dòng đầu:

```
5205379727,108246.36000000,0.00023000,24.89666280,1756684800178247,False,True
    id         price          qty      quote_qty    time (µs!)    is_buyer_maker  is_best_match
```

**Chuyển đổi CSV → contract `Trade`** (dùng chung cho replay và batch, nên hai đường cho ra cùng một dữ liệu):

| Cột CSV | Trường `Trade` | Quy tắc |
|---|---|---|
| (tên file `BTCUSDT-...`) | `symbol` = `BTC-USDT` | tra `conf/symbols.yaml` (Binance → canonical) |
| | `exchange` = `binance` | hằng số |
| `id` 5205379727 | `trade_id` = `"5205379727"` | đổi sang chuỗi |
| `price`, `qty` | `price` = 108246.36, `qty` = 0.00023 | giữ nguyên |
| `time` 1756684800178247 | `event_ts` = 1756684800178 | đổi đơn vị theo độ lớn: 16 chữ số = µs → chia 1000 |
| `is_buyer_maker` False | `side` = `buy` | buyer là maker thì taker bán (`sell`), ngược lại `buy` |
| | `ingest_ts` | thời điểm nạp / gửi |
| | `schema_version` = 1 | |
| `quote_qty`, `is_best_match` | (bỏ) | `quote_qty` = price × qty, tính lại được |

**② Replay → Kafka `raw.trades`** (key = `BTC-USDT`; lệnh `--dry-run` in đúng message này ra màn hình):

```json
{"exchange":"binance","symbol":"BTC-USDT","trade_id":"5205379727","price":108246.36,"qty":0.00023,"side":"buy","event_ts":1756684800178,"ingest_ts":1792639480914,"schema_version":1}
```

Với `--rebase-time`, `event_ts` được dời sao cho trade đầu tiên rơi vào "bây giờ", khoảng cách giữa các trade
giữ nguyên.

**③ batch_load_archive → `bronze/archive_trades/date=2025-09-01/part-*.parquet`** (đúng `contracts.BRONZE_COLUMNS`):

| key | value | topic | partition | offset | kafka_ts (UTC) | source | date | hour |
|---|---|---|---|---|---|---|---|---|
| BTC-USDT | JSON `Trade` như ở ② | `archive` | -1 | 0 (dòng thứ 0 của file) | 2025-09-01 00:00:00.178 | `archive` | 2025-09-01 | 0 |

Bronze lưu bản ghi "thô" theo đúng hình dạng mà `stream_bronze` của C lưu từ Kafka. Nhờ vậy silver chỉ cần một
cách đọc duy nhất cho cả hai nguồn.

**④ batch_silver → `silver/trades/date=2025-09-01/part-*.parquet`** (cột có kiểu, đã kiểm tra, đã dedupe):

| exchange | symbol | trade_id | price | qty | side | event_ts | ingest_ts | schema_version | event_time (UTC) | date |
|---|---|---|---|---|---|---|---|---|---|---|
| binance | BTC-USDT | 5205379727 | 108246.36 | 0.00023 | buy | 1756684800178 | 1792639505731 | 1 | 2025-09-01 00:00:00.178 | 2025-09-01 |

Nếu Kafka (qua `stream_bronze`) cũng có trade `(binance, BTC-USDT, 5205379727)` thì silver chỉ giữ **một** bản.
Dòng archive nào vi phạm luật kiểm tra sẽ sang `quarantine/archive_trades` kèm cột `reason`, không bị xoá âm
thầm. (Dòng lỗi đến từ Kafka đã được `stream_ohlcv` của C đưa vào `quarantine/trades`.)

**⑤ profile:** dòng trên được đếm vào `BTC-USDT | 2025-09-01 | 2,729,384 | 00:00:00.178 | 23:59:59.376 | nulls 0`.

Nến (klines) đi đúng luồng này. Ví dụ dòng CSV
`1756684800000000,108246.36,108260.00,108210.66,108260.00,15.88924,1756684859999999,1719711.24,2717,...` trở
thành `Kline(open_ts=1756684800000, close_ts=1756684859999, ..., trades=2717, is_closed=True)` rồi vào
`silver/klines`, dedupe theo `(exchange, symbol, interval, open_ts)`.

### 2.3 Cấu trúc thư mục output (lake)

```
data/lake/                                  ← CRYPTO_LAKE_ROOT (cluster: hdfs://hdfs-namenode.storage:8020/lake)
├── bronze/
│   ├── archive_trades/date=2025-09-01/     ← ③ batch_load_archive
│   ├── archive_klines/date=2025-08-01/ ...
│   ├── trades/date=.../hour=.../           ← stream_bronze (C), silver đọc thêm
│   └── klines/date=.../hour=.../
├── silver/
│   ├── trades/date=2025-09-01/             ← ④ batch_silver (1 file/ngày, sort symbol, event_ts)
│   └── klines/date=2025-08-01/ ...
├── quarantine/
│   ├── archive_trades/date=.../            ← ④ dòng lỗi của archive + reason (D)
│   ├── klines/date=.../                    ← ④ nến lỗi + reason (D)
│   └── trades/date=.../                    ← stream_ohlcv (C), streaming sink: D không ghi vào
├── raw/archive/<kind>/<SYMBOL>/*.csv       ← ① trên cluster (Job archive-download), input của ③
└── _profile/{storage,summary,trades_by_symbol_day,klines_by_symbol_day}/   ← ⑤
<spark.sql.warehouse.dir>/silver.db/trades_bucketed/date=.../   ← ④ bảng catalog, 16 bucket theo symbol
```

---

## 3. Các công cụ của D và cách chúng hoạt động

### 3.1 `crypto backfill download`: tải archive từ Binance

```bash
crypto backfill download --symbols BTCUSDT,ETHUSDT --kind trades --start 2025-09-01 --end 2025-09-30 --dest ./data/archive
crypto backfill download --symbols BTCUSDT --kind klines --start 2023-10-01 --end 2025-09-30 --dest hdfs://hdfs-namenode.storage:8020/raw
make data-download          # bộ checkpoint: 30 ngày trades + 2 năm klines 1m, 10 symbol theo dõi
```

Cách hoạt động ([ingest/archive.py](src/cryptopipe/ingest/archive.py)):

1. **Lập danh sách file.** Trades: một file mỗi ngày từ `--start` đến `--end`. Klines: một file mỗi tháng. URL
   tạo bởi `archive_url()`.
2. **Tải song song 4 luồng** (`ThreadPoolExecutor`, dùng chung một `httpx.Client`). Mỗi file:
   * Nếu `.csv` đã có thì **bỏ qua**. File `.csv` chỉ xuất hiện sau khi checksum đã đúng, nên có nó nghĩa là
     file đã hoàn chỉnh.
   * Nếu còn `.zip` từ lần chạy bị ngắt và zip đó verify đúng thì **dùng lại**, không tải nữa.
   * Ngược lại: tải `.CHECKSUM`, sau đó tải zip dạng stream vào `*.part`. Tải xong mới `rename`, nên một file
     tải dở không bao giờ bị coi là file hoàn chỉnh.
3. **Kiểm tra SHA256** (`verify_checksum`): băm zip theo từng khối 1 MB rồi so với mã trong `.CHECKSUM`. Sai
   thì xoá và thử lại; lỗi mạng hay lỗi 5xx cũng thử lại. Tối đa 3 lần, nghỉ 2 s rồi 4 s giữa các lần. Vẫn sai
   thì báo `ArchiveError`.
4. **404** (file chưa phát hành, symbol chưa niêm yết): bỏ qua và ghi cảnh báo. Riêng klines: tháng hiện tại
   chưa có file tháng thì tự lấy **file theo ngày** (`daily/klines/...`).
5. **Giải nén** CSV ra `*.csv.part` rồi đổi tên thành `.csv`, xoá zip để tiết kiệm đĩa, giữ lại `.CHECKSUM` làm
   bằng chứng nguồn gốc.
6. **Đích HDFS** (`--dest hdfs://...`): kiểm tra `hdfs dfs -test -e` (đã có thì bỏ qua), tải về thư mục tạm,
   `hdfs dfs -put -f` lên HDFS rồi xoá bản tạm.

Kết quả thật: 2 ngày BTCUSDT (410 MB CSV) mất khoảng 4 s. Chạy lại lần hai gửi **0** request HTTP.

### 3.2 `crypto replay`: phát lại lịch sử vào Kafka

```bash
crypto replay --path ./data/archive/trades --speed 50 --dry-run | head   # xem trước, không cần Kafka
crypto replay --path ./data/archive/trades --rate 5000                   # 5000 msg/s, dùng cho load test
crypto replay --path ./data/archive/trades/BTCUSDT --speed 10 --rebase-time   # làm "live" cho buổi demo
```

Cách hoạt động ([ingest/replay.py](src/cryptopipe/ingest/replay.py)):

1. **Tìm file.** `--path` là một file hoặc một thư mục (tìm đệ quy `*.csv`). Symbol của mỗi file lấy từ tên file
   (`BTCUSDT-trades-...`), không có thì lấy từ tên thư mục (`trades/BTCUSDT/`). Hàm `replay()` có tham số
   `symbol` để ép symbol (lệnh CLI chưa có cờ này).
2. **Gộp theo thời gian.** Mỗi file đọc từng dòng qua một generator (không nạp cả file vào RAM). `heapq.merge`
   trộn tất cả các file theo `(event_ts, id)`, giống trộn nhiều danh sách đã sắp xếp. Mỗi file archive vốn đã
   sắp xếp sẵn.
3. **Điều tốc.** Với trade thứ *n*, thời điểm phải gửi là `(event_ts − event_ts_đầu) / 1000 / speed` giây (theo
   `--speed`) hoặc `n / rate` giây (theo `--rate`). Nếu đang đi trước đồng hồ thì `sleep` phần chênh lệch.
   `--speed 0` là chạy nhanh nhất có thể.
4. **Kiểm tra** từng dòng bằng model pydantic `Trade` (giá > 0, symbol hợp lệ, ...). Dòng hỏng gửi sang
   `dlq.ingest` (`source = "replay"`, kèm lý do).
5. **Gửi** `producer.produce("raw.trades", key=symbol, value=json)`. Nếu hàng đợi đầy (`BufferError`) thì
   `poll` cho các message cũ đi bớt rồi gửi lại; xong thì `flush()`. Chỉ dùng API chuẩn của confluent-kafka nên
   không phụ thuộc vào code của B.

Kết quả thật: một ngày (2,73 triệu trade) chạy hết tốc lực mất 11,3 s (khoảng 240k msg/s). `--speed 50` giữ
được khoảng 49× thời gian thực, thứ tự đúng.

### 3.3 `crypto job run batch_load_archive`: CSV → bronze

```bash
crypto job run batch_load_archive --local --input ./data/archive/trades
crypto job run batch_load_archive --local --kind klines --input ./data/archive/klines
crypto job run batch_load_archive --local --input one.csv --symbol BTC-USDT        # file không theo tên chuẩn
```

Cách hoạt động ([jobs/batch_load_archive.py](src/cryptopipe/jobs/batch_load_archive.py), logic thuần ở [transforms/archive.py](src/cryptopipe/transforms/archive.py)):

1. Spark đọc mọi `*.csv` dưới `--input` (mặc định: `raw/archive/<kind>` trong lake) với schema cố định (`ARCHIVE_TRADES_SCHEMA` / `ARCHIVE_KLINES_SCHEMA`),
   bỏ dòng header nếu có.
2. `with_file_offsets`: thêm `source_file` và `offset` = số thứ tự dòng trong file (`row_number` theo file, sắp
   theo id). Đây là thông tin lineage theo contract.
3. Lấy symbol từ tên file bằng regex, rồi tra bảng Binance → canonical (`create_map` từ `symbols.yaml`). File
   của symbol không theo dõi được liệt kê là "skipped".
4. `archive_trades_to_contract` / `archive_klines_to_contract`: đổi sang cột contract như bảng ở mục 2.2.
   `epoch_to_ms` dùng phép chia số nguyên `div` nên không sai số làm tròn.
5. `contract_to_bronze`: đóng gói thành `BRONZE_COLUMNS` (`value` = JSON). `date`/`hour` lấy theo **event time**,
   nên nạp lại cùng file sẽ rơi vào cùng partition.
6. **Chặn mất dữ liệu**: đọc các partition ngày sắp ghi đè; nếu trong đó có symbol khác không thuộc lần chạy này
   thì dừng (exit 1). Muốn ghi đè thật thì thêm `--replace-dates`.
7. Ghi Parquet `partitionBy("date")` với **dynamic partition overwrite**: chỉ thay các ngày có trong dữ liệu
   mới, các ngày khác giữ nguyên.

### 3.4 `crypto job run batch_silver`: bronze → silver

```bash
crypto job run batch_silver --local                            # rebuild tất cả (trades + klines)
crypto job run batch_silver --local --dates 2025-09-01         # chỉ rebuild một ngày (lịch chạy theo giờ)
crypto job run batch_silver --local --kind trades --no-bucketed
crypto job run batch_silver --local --input tests/fixtures/trades_normalized.jsonl   # chạy thử không cần lake
```

Cách hoạt động ([jobs/batch_silver.py](src/cryptopipe/jobs/batch_silver.py)):

1. **Đọc và gộp** cột `value` của `bronze/trades` (stream, do C ghi) và `bronze/archive_trades` (do D ghi). Bảng
   nào chưa có thì bỏ qua. Với `--dates D`, đọc partition bronze D và D+1, vì trade đến muộn qua nửa đêm nằm
   trong bronze ngày D+1.
2. **Parse** (`parse_trades` của C): `from_json` với `to_spark_schema(Trade)`, thêm `event_time`, `date`, `hour`
   theo event time, giữ cột `raw`.
3. **Kiểm tra** (`validate_trades` của C). Luật đầu tiên bị vi phạm thành `reason`: `malformed` →
   `unknown_exchange` → `unknown_symbol` → `non_positive_price` → `non_positive_qty` → `invalid_side` →
   `future_timestamp` (event lớn hơn ingest hoặc hiện tại quá 5 phút); C đã bổ sung thêm `unknown_fields`,
   `unsupported_schema_version`, `empty_trade_id`, `non_finite_*`, `invalid_timestamp`. Dòng lỗi của archive
   ghi vào `quarantine/archive_trades`; dòng lỗi từ stream chỉ được đếm (C đã ghi chúng vào `quarantine/trades`).
   Trước khi ghi, job kiểm tra thư mục đích: có `_spark_metadata` (sink streaming) thì dừng với lỗi rõ ràng.
   Klines dùng `validate_klines` (thêm luật OHLC nhất quán, nến phải đóng).
4. **Dedupe** theo `(exchange, symbol, trade_id)`. Đây là chỗ loại bỏ phần trùng giữa stream và archive (Lambda
   overlap).
5. **Ghi silver**: mỗi ngày một task, sắp xếp `date, symbol, event_ts`. Nhờ vậy min/max của từng row group
   Parquet giúp Spark bỏ qua dữ liệu khi lọc theo symbol hoặc thời gian. Ghi với dynamic partition overwrite.
6. **Bảng bucketed** `silver.trades_bucketed`: Parquet, partition theo `date`, `CLUSTERED BY (symbol) SORTED BY
   (symbol, event_ts) INTO 16 BUCKETS`. Chưa có Hive Metastore nên catalog chỉ sống trong một session; mỗi lần
   chạy, bảng được tạo lại trỏ vào thư mục cũ, chạy `RECOVER PARTITIONS`, rồi `insertInto` ghi đè các ngày mới.
   Bảng này phục vụ thí nghiệm join/bucketing ở B2.
7. In bảng tóm tắt: rows in, invalid, duplicates removed, rows out, các ngày đã ghi.

### 3.5 `crypto job run profile`: báo cáo dữ liệu

```bash
crypto job run profile --local --raw ./data/archive --detail
```

Cách hoạt động ([jobs/profile.py](src/cryptopipe/jobs/profile.py)): dùng Hadoop FileSystem API
(`getContentSummary`) đo dung lượng và số file từng bảng (cả `file://` lẫn `hdfs://`) và thư mục CSV gốc
(mặc định `raw/archive` trong lake, hoặc `--raw`), rồi
tính tỉ lệ Parquet/CSV. Với mỗi bảng silver: số dòng, thời điểm event đầu/cuối (format UTC ngay trong Spark),
số giá trị null theo symbol/ngày, và số dòng trùng bị loại (= bronze − quarantine − silver). Kết quả in thành
bảng Markdown (dán thẳng vào `docs/data.md`) và ghi CSV vào `_profile/`.

---

## 4. Các kỹ thuật Data Engineering được dùng và cách chúng hoạt động

Mục này giải thích **vì sao** các công cụ ở mục 3 được viết như vậy. Mỗi kỹ thuật gồm: ở đâu trong code, cơ chế
bên trong, thiếu nó thì sao, và bằng chứng (test hoặc số liệu thật).

### 4.1 Kiến trúc dữ liệu

#### a) Medallion architecture (bronze → silver → gold)

* **Ở đâu:** `bronze/*` do ③ ghi, `silver/*` do ④ ghi; `gold/*` để dành cho B2.
* **Cơ chế:** chia lake thành các tầng theo mức độ "sạch":
  * **Bronze** giữ bản ghi gần như nguyên gốc (`value` = JSON) cùng thông tin nguồn gốc. Bronze không bao giờ
    lọc hay sửa dữ liệu.
  * **Silver** là dữ liệu đã có kiểu, đã kiểm tra, đã dedupe; mọi phân tích đọc từ đây.
  * **Gold** là bảng tổng hợp theo nhu cầu nghiệp vụ (chỉ báo, thống kê ngày).
* **Vì sao:** khi luật kiểm tra hay dedupe thay đổi (C "harden" transforms, hoặc phát hiện bug), ta chỉ cần chạy
  lại ④ từ bronze, không phải tải lại từ Binance hay replay Kafka. Bronze là nguồn sự thật để tính lại.
* **Bằng chứng:** silver được rebuild nhiều lần trong test (`test_silver_merges_stream_and_archive_bronze` chạy
  ④ hai lần) mà bronze không đổi.

#### b) Data contract và schema enforcement

* **Ở đâu:** model `Trade`/`Kline` trong `schemas/`, `to_spark_schema(Model)`, `contracts.BRONZE_COLUMNS`.
* **Cơ chế:** chỉ có **một định nghĩa schema** (pydantic). Python dùng nó để kiểm tra từng message (replay), còn
  Spark dùng chính nó, đổi sang `StructType`, để đọc JSON (`from_json`). Archive được đổi sang **đúng JSON của
  `Trade`** trước khi vào bronze, nên silver không cần biết dòng đó đến từ Kafka hay từ file CSV
  (*schema-on-read* với một schema duy nhất).
* **Vì sao:** không có contract thì mỗi đường (stream, archive) sẽ tự đặt tên và kiểu cột. Đến lúc union sẽ lệch
  kiểu (`trade_id` long ở bên này, string ở bên kia), và dedupe giữa hai nguồn sẽ thất bại âm thầm.
* **Bằng chứng:** `test_contract_types_match_the_trade_schema` (kiểu từng cột trùng với `to_spark_schema(Trade)`),
  `test_bronze_rows_round_trip_through_silver_parsing` (bronze archive parse qua `parse_trades` của C: 0 dòng lỗi).

#### c) Lineage (truy vết nguồn gốc)

* **Ở đâu:** cột `topic`, `partition`, `offset`, `kafka_ts`, `source` trong bronze; `with_file_offsets()`.
* **Cơ chế:** dòng từ Kafka mang `topic/partition/offset` thật. Dòng từ archive mang `topic="archive"`,
  `partition=-1`, `offset` = số thứ tự dòng trong file CSV. Số thứ tự được tính bằng `row_number()` trên window
  `PARTITION BY source_file ORDER BY id`; `input_file_name()` phải gọi ngay sau khi đọc file, trước bất kỳ
  shuffle nào.
* **Vì sao:** khi silver có một con số lạ, ta lần ngược được chính xác message hoặc dòng CSV nào sinh ra nó.
* **Bằng chứng:** test kiểm tra `offset` chạy từ 0 đến 999, đúng 1000 giá trị khác nhau.

### 4.2 Độ tin cậy: chạy lại bao nhiêu lần cũng đúng

#### a) Idempotency (chạy lại không sinh dữ liệu trùng)

Một pipeline batch sẽ bị chạy lại: job lỗi giữa chừng, lịch chạy theo giờ, sửa bug. Ba cơ chế bảo đảm chạy lại cho
cùng kết quả:

1. **Download bỏ qua file đã xong:** file `.csv` chỉ được tạo sau khi checksum đúng, nên "có `.csv`" tương đương
   với "đã xong". Bằng chứng: lần chạy thứ hai gửi **0** request HTTP.
2. **Dynamic partition overwrite** (③ ④). Spark ghi dữ liệu mới vào thư mục tạm `.spark-staging-<jobId>/` bên
   trong bảng. Khi job **commit**, với mỗi partition *có trong dữ liệu mới* (ví dụ `date=2025-09-01`), Spark xoá
   thư mục partition cũ và đổi tên thư mục tạm vào thay. Partition không có trong dữ liệu mới thì giữ nguyên.
   ```
   trước:  date=2025-08-31/  date=2025-09-01/(cũ)
   ghi dữ liệu chỉ có ngày 09-01  →  date=2025-08-31/ (giữ nguyên)  date=2025-09-01/(mới)
   ```
   So sánh với hai chế độ khác: `append` khi chạy lại sẽ nhân đôi dữ liệu; `overwrite` tĩnh thì xoá cả bảng.
3. **Partition theo event time, không theo giờ nạp:** cùng một file CSV luôn rơi vào cùng `date=`, nên lần chạy lại
   ghi đè đúng chỗ cũ. Nếu dùng giờ nạp, mỗi lần chạy sẽ tạo ra một partition mới và dữ liệu bị lặp.

Bằng chứng: `test_load_archive_writes_bronze_and_is_idempotent` (chạy 2 lần vẫn 1.000 dòng), ④ chạy 2 lần vẫn
1.492 dòng.

#### b) Atomic write (ghi nguyên tử)

* **Ở đâu:** `_get()` và bước giải nén trong `archive.py`.
* **Cơ chế:** ghi vào `x.zip.part` / `x.csv.part`, ghi xong mới `os.replace()` sang tên thật. Trên cùng một
  filesystem, `rename` là thao tác nguyên tử: người đọc chỉ thấy hoặc chưa có file, hoặc file đầy đủ, không bao
  giờ thấy file dở dang. Spark dùng cùng nguyên lý cho commit (thư mục tạm rồi rename).
* **Vì sao:** mất mạng hay Ctrl+C giữa chừng sẽ để lại file cụt. Nếu file cụt mang tên thật thì lần sau sẽ bị
  coi là "đã xong" và dữ liệu thiếu mãi mãi.

#### c) Kiểm tra toàn vẹn (checksum) + retry với exponential backoff

* **Cơ chế:** đọc zip theo khối 1 MB, đưa vào `hashlib.sha256`; RAM dùng cố định dù file lớn đến đâu. So với mã
  Binance công bố trong `.CHECKSUM`. Sai, hoặc lỗi mạng/5xx: xoá file, nghỉ **2 s rồi 4 s** (thời gian chờ tăng
  gấp đôi để không dồn dập vào server), tối đa 3 lần, rồi báo `ArchiveError`. Lỗi 404 không retry, vì file chưa
  tồn tại thì thử lại cũng vô ích.
* **Bằng chứng:** `test_download_checksum_mismatch_raises` (đúng 3 lần tải zip rồi báo lỗi, không để lại `.csv`).

#### d) Resumable (tiếp tục từ chỗ dừng)

Zip đã tải và verify đúng nhưng chưa kịp giải nén (bị ngắt) sẽ được dùng lại, không tải lại. Bằng chứng:
`test_download_resumes_from_a_verified_zip` (0 request).

#### e) Chặn ghi đè phá huỷ (destructive-write guard)

* **Vấn đề:** bronze archive chỉ partition theo `date`. Hôm qua nạp BTC ngày 09-01, hôm nay nạp ETH ngày 09-01
  thì dynamic overwrite **thay cả partition**, và BTC biến mất.
* **Cơ chế:** trước khi ghi, ③ đọc cột `key` của các partition ngày sắp ghi (Parquet chỉ đọc đúng cột đó nên
  nhanh). Có symbol ngoài lần chạy này thì dừng (exit 1) và giải thích. Muốn ghi đè thật thì phải nói rõ bằng
  `--replace-dates`.
* **Bằng chứng:** `test_load_archive_refuses_to_drop_other_symbols`.

#### f) Không bao giờ ghi vào thư mục của streaming sink (đợt 2)

* **Vấn đề:** thư mục do Structured Streaming ghi (file sink) có `_spark_metadata/`, một log liệt kê đúng những
  file thuộc về bảng. Reader dùng log này thay vì liệt kê thư mục, nên file do batch ghi thêm vào sẽ **vô hình**.
  Còn nếu batch ghi đè, các file mà log đang trỏ tới bị xoá và reader **lỗi FileNotFound**.
* **Cơ chế:** `write_partitioned()` kiểm tra `<đích>/_spark_metadata` trước khi ghi; có thì dừng với lỗi rõ ràng.
  Mỗi thư mục chỉ có **một người ghi**: `quarantine/trades` thuộc `stream_ohlcv` (C), `quarantine/archive_trades`
  thuộc `batch_silver` (D).
* **Bằng chứng:** `test_silver_never_writes_into_a_streaming_sink`, `test_archive_rejects_go_to_archive_quarantine`.

### 4.3 Thời gian

#### a) Event time và ingestion time

`event_ts` là thời điểm sàn khớp lệnh; `ingest_ts` là thời điểm hệ thống nhận được. Mọi partition (`date`,
`hour`), mọi sắp xếp và gộp đều dùng **event time**. Lý do: dữ liệu lịch sử nạp hôm nay vẫn phải nằm đúng ngày
nó xảy ra. Hai giá trị này được giữ riêng, không bao giờ trộn.

#### b) Chuẩn hoá đơn vị ngay tại biên (normalize at the boundary)

* **Vấn đề:** archive Binance dùng µs từ 2025 (16 chữ số), ms trước đó.
* **Cơ chế:** nhận diện theo **độ lớn** giá trị: `< 10¹¹` là giây, `< 10¹⁴` là ms, `< 10¹⁷` là µs, còn lại là ns.
  Ngưỡng an toàn vì các khoảng không chồng lên nhau trong mọi năm thực tế. Spark dùng phép chia số nguyên `div`:
  số 16 chữ số vượt độ chính xác của double (2⁵³ ≈ 9·10¹⁵), nên chia kiểu double có thể lệch 1 ms.
* **Vì sao tại biên:** đổi một lần lúc dữ liệu đi vào hệ thống. Mọi tầng sau đó chỉ biết ms, không phải tự đoán
  đơn vị.
* **Bằng chứng:** klines thật đủ 1.440 nến/ngày từ 00:00 đến 23:59 UTC; test với cả 4 đơn vị.

#### c) Dữ liệu đến muộn (late data)

Bronze stream partition theo giờ Kafka nhận, giờ này luôn ≥ event time. Một trade lúc 23:59:59 ngày D có thể
nằm trong bronze ngày D+1. Vì vậy `--dates D` đọc bronze **D và D+1**, rồi mới lọc silver theo event date D.

#### d) UTC ở mọi nơi

Spark session chạy với timezone UTC. Một lỗi đã gặp: `collect()` đổi timestamp sang giờ máy (+7h). Cách sửa là
format chuỗi UTC ngay trong Spark trước khi đưa về Python.

### 4.4 Chất lượng dữ liệu

#### a) Validation + quarantine / dead-letter queue

* **Cơ chế:** danh sách luật **có thứ tự**; luật đầu tiên bị vi phạm thành `reason` (một biểu thức `CASE WHEN`
  lồng nhau, tính trong một lượt). Dòng tốt sang silver. Dòng xấu sang `quarantine/` (batch) hoặc topic
  `dlq.ingest` (replay), **kèm lý do và dữ liệu gốc**.
* **Vì sao:** xoá dòng lỗi âm thầm thì không ai biết dữ liệu đang thiếu; để dòng lỗi lọt vào silver thì sai số
  liệu. Quarantine cho phép đếm, điều tra và nạp lại sau khi sửa.
* **Bằng chứng:** fixture có 3 dòng lỗi thì quarantine có đúng 3 lý do; replay gửi dòng hỏng và giá âm vào DLQ.

#### b) Deduplication theo business key: "effectively-once"

* **Vấn đề:** Kafka đảm bảo *at-least-once*: producer retry, hay reconnect rồi backfill, đều có thể gửi trùng.
  Thêm nữa, archive và stream chứa **cùng các trade** (Lambda overlap).
* **Cơ chế:** khoá nghiệp vụ `(exchange, symbol, trade_id)`. Trade id của Binance là duy nhất và giống nhau giữa
  WebSocket và archive. `dropDuplicates` gom các dòng cùng khoá về một chỗ (shuffle theo hash của khoá) và giữ
  một dòng. Kết quả: dù đầu vào trùng bao nhiêu lần, đầu ra vẫn đúng, tức là *at-least-once* cộng *dedupe* cho
  ra *effectively-once*.
* **Bằng chứng:** 1.000 trade archive cộng 500 dòng fixture (5 dòng trùng) cộng 100 trade lặp lại giữa stream và
  archive cho ra **đúng 1.492** dòng silver, và không khoá nào xuất hiện 2 lần.

#### c) Đối soát (reconciliation) và profiling

`profile` kiểm tra phương trình **bronze = quarantine + duplicates + silver** (số trùng được suy ra từ phương
trình này), cộng thêm số null, khoảng thời gian min/max và số dòng theo symbol/ngày. Đây là cách phát hiện mất
dữ liệu mà không cần nhìn từng dòng. Ví dụ: một ngày ít hơn 1.440 nến nghĩa là thiếu dữ liệu.

### 4.5 Lưu trữ và hiệu năng

#### a) Lưu trữ dạng cột: Parquet

Parquet lưu **theo cột**: các giá trị của một cột nằm cạnh nhau nên nén rất tốt. Cột `symbol` lặp lại được
dictionary encoding; giá và thời gian tăng dần thì nén hiệu quả. Truy vấn chỉ cần 2 cột thì chỉ đọc 2 cột đó
(column pruning). Bằng chứng: 391,7 MB CSV giảm còn **51,6 MB** silver (tỉ lệ 0,13). Bronze lớn hơn (tỉ lệ 0,32)
vì còn giữ JSON thô.

#### b) Partitioning + partition pruning

Dữ liệu được ghi thành các thư mục `date=YYYY-MM-DD/` (kiểu Hive). Khi truy vấn có điều kiện `WHERE date = '2025-09-01'`, Spark chỉ
liệt kê và đọc **đúng thư mục đó** (partition pruning), bỏ qua toàn bộ các ngày khác. Chọn `date` vì truy vấn
theo khoảng thời gian là phổ biến nhất, và mỗi ngày đủ lớn (BTC một mình khoảng 26 MB silver/ngày; 10 symbol
khoảng vài trăm MB/ngày) để không sinh nhiều file nhỏ.

#### c) Sắp xếp trong file + bỏ qua row group (data skipping)

* **Cơ chế:** file Parquet chia thành các *row group*; mỗi row group lưu **min/max** của từng cột. Silver được
  ghi mỗi ngày một task, sắp theo `symbol, event_ts`, nên trong file các dòng BTC nằm liền một khối, ETH một khối.
  Truy vấn `WHERE symbol = 'ETH-USDT'` được đẩy xuống reader (predicate pushdown); reader so với min/max và **bỏ
  qua** các row group chắc chắn không chứa ETH. Nếu không sắp xếp, mọi row group đều có min = ADA, max = XRP và
  không bỏ được cái nào.
* **Bài học đã gặp:** sort phải bắt đầu bằng cột partition (`date, symbol, event_ts`). Nếu không, Spark ≥ 3.4
  chèn sort riêng theo `date` (không ổn định) và làm mất thứ tự. Test `test_silver_files_are_sorted_by_symbol_and_time`
  đọc thứ tự **thật trong file** để bắt lỗi này.
* **Kích thước file:** `repartition(date)` cho ra **1 file/ngày**, tránh vấn đề "small files". Hàng nghìn file
  nhỏ làm NameNode của HDFS và bước liệt kê file của Spark chậm đi.

#### d) Bucketing (`silver.trades_bucketed`)

* **Cơ chế:** khi ghi, mỗi dòng được tính `bucket = pmod(murmur3_hash(symbol), 16)` và vào file của bucket đó
  (tên file có hậu tố `_00000` đến `_00015`). Mọi dòng của BTC luôn nằm trong cùng một bucket. Thông tin "bảng
  được bucket theo `symbol`, 16 bucket, sắp theo `symbol, event_ts`" lưu trong catalog.
* **Lợi ích:** khi join hai bảng cùng bucket theo `symbol` với cùng số bucket, bucket *i* chỉ cần ghép với bucket
  *i*. Spark **bỏ bước shuffle** (không còn `Exchange` trong plan), mà shuffle là bước tốn kém nhất của join. Các
  thí nghiệm join/bucketing ở B2 dựa vào bảng này để so sánh có bucketing và không.
* **Giới hạn hiện tại:** chưa có Hive Metastore nên catalog mất khi hết session. Mỗi lần chạy, bảng được tạo lại
  trỏ vào thư mục cũ, rồi `RECOVER PARTITIONS` để tìm lại các partition.

#### e) Quản lý bộ nhớ: cache đúng chỗ

Spark *lazy*: mỗi action (`count`, `write`) tính lại cả chuỗi từ đầu, trừ khi DataFrame được `persist`. Quy tắc
đã áp dụng: chỉ cache DataFrame **nhỏ nhất mà được dùng lại** (silver, đọc 2 lần: ghi Parquet và ghi bảng
bucketed). Không cache DataFrame còn mang cột JSON thô. Bằng chứng: trước khi sửa thì OOM với 5,3 triệu dòng;
sau khi sửa thì chạy xong trong 146,6 s với heap 1 GB.

### 4.6 Xử lý luồng và I/O

#### a) K-way merge dạng streaming (replay)

* **Cơ chế:** mỗi file CSV đã được sắp xếp theo thời gian. `heapq.merge` giữ một **heap gồm k phần tử**, mỗi
  phần tử là dòng hiện tại của một file. Mỗi bước lấy ra dòng nhỏ nhất (O(log k)) và đọc dòng tiếp theo của file
  vừa lấy. RAM chỉ cần **O(k)** dòng, dù tổng dữ liệu là hàng chục GB. Đây chính là bước merge của external sort.
* **Vì sao:** cách thông thường là đọc hết rồi sort, cần đủ RAM chứa mọi file, và với 30 ngày × 10 symbol thì
  không khả thi.

#### b) Điều tốc theo lịch tuyệt đối (rate limiting không trôi)

Không `sleep` một khoảng cố định sau mỗi message, vì thời gian xử lý sẽ cộng dồn làm tốc độ thật chậm dần. Thay
vào đó, mỗi message có **thời điểm phải gửi** tính từ lúc bắt đầu (`(event_ts − đầu)/speed` hoặc `n/rate`); chỉ
`sleep(thời điểm phải gửi − thời gian đã trôi)` khi đang đi trước. Đi sau thì gửi ngay để đuổi kịp. Bằng chứng:
`--speed 50` đo được khoảng 49× (phần hụt là thời gian khởi động); test với đồng hồ ảo khớp đúng công thức.

#### c) Backpressure

Producer Kafka có hàng đợi nội bộ giới hạn. Khi đầy, `produce()` báo `BufferError`; replay gọi `poll(0.5)` để chờ
các message cũ được gửi đi rồi thử lại, thay vì làm rơi message hoặc tràn bộ nhớ.

#### d) Song song cho I/O

Tải file chủ yếu là chờ mạng (I/O-bound), nên dùng **4 thread** chung một kết nối HTTP (connection pooling).
GIL của Python không cản trở việc này vì thread nhả GIL trong lúc chờ mạng. Phần nặng CPU (parse, dedupe) để
Spark phân tán trên các executor.

### 4.7 Kiểm thử pipeline dữ liệu

* **Test tách khỏi hạ tầng:** logic nằm trong hàm thuần `DataFrame → DataFrame` (`transforms/`); job chỉ là vỏ
  mỏng. Nhờ vậy test chạy với Spark local, không cần Kafka, HDFS hay Cassandra.
* **Test giả (fakes) thay vì mạng thật:** server Binance giả, Kafka producer giả, đồng hồ ảo. Test nhanh (khoảng
  20 s cho cả bộ), lặp lại được, không phụ thuộc mạng.
* **Test bất biến dữ liệu**, không chỉ "chạy không lỗi": idempotent (chạy 2 lần cùng kết quả), không khoá trùng,
  thứ tự trong file, phương trình đối soát số dòng.

### 4.8 Kỹ thuật chưa dùng (để dành cho các mốc sau)

| Kỹ thuật | Khi nào | Ghi chú |
|---|---|---|
| Hive Metastore | B2.6 | catalog bền vững, bỏ được bước đăng ký lại bảng bucketed |
| Slowly Changing Dimension (SCD type 2) | B1.1 | lưu lịch sử metadata tài sản theo ngày |
| Cost-based optimizer (`ANALYZE TABLE`), AQE skew join, broadcast join | B2.4, B2.5 | cần bảng bucketed + metadata ở trên |
| Orchestration (Airflow / ScheduledSparkApplication) | A7, B5 | chạy ④ theo giờ với `--dates` |
| Định dạng bảng ACID (Delta Lake / Iceberg) | ngoài kế hoạch | hiện dùng Parquet + dynamic overwrite (đủ cho batch idempotent) |

---

## 5. Công cụ hỗ trợ phát triển và kiểm thử

| Công cụ | Dùng để | Cách hoạt động |
|---|---|---|
| `make install` / `lint` / `test` / `fixtures-check` / `demo` | quy trình chuẩn của repo | `install` tạo `.venv` và `pip install -e .[dev]`; `lint` = `ruff check` + `ruff format --check`; `test` = `pytest -m "not integration"` |
| `pytest` + fixture `spark` | test Spark không cần cluster | một SparkSession local dùng chung cho cả lần chạy (`tests/conftest.py`), timezone UTC |
| `httpx.MockTransport` (lớp `FakeArchive` trong test) | test downloader không cần mạng | giả lập data.binance.vision: tạo zip trong RAM kèm `.CHECKSUM` đúng hoặc sai, trả 404 cho file chưa "phát hành", đếm số request để chứng minh chạy lại không tải lại |
| `FakeProducer` | test replay không cần Kafka | ghi lại mọi lệnh `produce(topic, key, value)` để kiểm tra topic, key, thứ tự, DLQ |
| `FakeClock` | test điều tốc mà không phải chờ | thay `time.monotonic`/`time.sleep` bằng đồng hồ ảo, so các khoảng `sleep` với công thức |
| `tmp_path` + `--lake-root` | mỗi test có lake riêng | jobs nhận `--lake-root`, nên test không đụng `/tmp/crypto-lake` hay lake thật |
| `ruff` | lint + format | dòng tối đa 120 ký tự, quy tắc E/F/W/I/B/UP/SIM theo `pyproject.toml` |
| `docs/journal/*.md` | ghi bài học | mỗi lỗi đáng học có một entry: triệu chứng, đã thử gì, số liệu, cách sửa, bài học |

---

## 6. Danh sách file

| File | Vai trò |
|---|---|
| [src/cryptopipe/ingest/archive.py](src/cryptopipe/ingest/archive.py) | ① downloader |
| [src/cryptopipe/ingest/replay.py](src/cryptopipe/ingest/replay.py) | ② replayer |
| [src/cryptopipe/transforms/archive.py](src/cryptopipe/transforms/archive.py) | CSV → contract → bronze (hàm thuần, có unit test) |
| [src/cryptopipe/transforms/klines.py](src/cryptopipe/transforms/klines.py) (mới) | parse / validate / dedupe klines |
| [src/cryptopipe/jobs/batch_load_archive.py](src/cryptopipe/jobs/batch_load_archive.py) | ③ |
| [src/cryptopipe/jobs/batch_silver.py](src/cryptopipe/jobs/batch_silver.py) | ④ |
| [src/cryptopipe/jobs/profile.py](src/cryptopipe/jobs/profile.py) | ⑤ |
| [src/cryptopipe/jobs/_batch.py](src/cryptopipe/jobs/_batch.py) (mới) | helper chung: tham số, Spark session, Hadoop FS, bảng Markdown |
| [Makefile](Makefile) `data-download` | tải bộ dữ liệu checkpoint |
| [deploy/spark/batch-silver.yaml](deploy/spark/batch-silver.yaml) (đợt 2) | `ScheduledSparkApplication` mỗi giờ, `--recent-days 2` |
| [deploy/spark/backfill/](deploy/spark/backfill/) (đợt 2) | Job tải archive vào HDFS, `load-archive`, `silver-rebuild`, `profile`, README runbook |
| [docs/data.md](docs/data.md), `docs/journal/` (không có trong repo) | tài liệu dữ liệu, 4 entry journal |
| `tests/unit/ingest/test_archive_download.py`, `tests/unit/transforms/test_archive_transform.py`, `tests/unit/transforms/test_klines.py`, `tests/unit/jobs/test_batch_jobs.py`, `tests/unit/jobs/test_batch_manifests.py` (đợt 2), `tests/integration/test_batch_layer.py` (đợt 2) | 60 unit test + 1 integration test của D |

**Thay đổi ngoài file của D** (cần owner liên quan review khi mở PR):

* [src/cryptopipe/cli.py](src/cryptopipe/cli.py): thêm 1 dòng `_setup_logging()` vào lệnh `backfill download` (lệnh của D) để thấy tiến độ tải.
* [tests/unit/test_cli.py](tests/unit/test_cli.py): bỏ 3 dòng kiểm tra lệnh của D "là stub, exit 2" vì giờ đã có code thật; thêm 2 test CLI thật cho `replay` và `job run profile`.
* [tests/unit/jobs/test_jobs_local.py](tests/unit/jobs/test_jobs_local.py): bỏ skip hai test của D, thêm `--lake-root tmp`.
* [Makefile](Makefile): target `data-download` vốn là placeholder ghi "owner D" (owner file là A).
* Đợt 2: `src/cryptopipe/contracts.py` + `docs/contracts.md` (thêm 2 đường dẫn, xem mục 0.5),
  `deploy/hdfs/base/lake-dirs.generated.txt` (sinh lại bằng script của A), `tests/unit/test_cli.py` (bỏ test stub
  lỗi thời làm treo `make test`), `tests/unit/jobs/test_jobs_local.py` (bỏ import thừa).

---

## 7. Kết quả tự kiểm thử

Mục này là kết quả **đợt 1** (trước khi pull code của nhóm). Kết quả đợt 2 ở [mục 0.3](#03-kết-quả-kiểm-tra-đợt-2).

### 7.1 Test tự động

| Lệnh | Kết quả |
|---|---|
| `make lint` (ruff check + format) | pass |
| `make test` | **110 passed, 9 skipped** (skip: 7 của B, 1 của C, 1 của E) |
| `make fixtures-check` | `OK: 3 generated and 5 captured fixtures match` |
| `crypto demo local` (walking skeleton) | vẫn ra 500 rows, 3 invalid, 5 duplicates, **60 candles** |

44 test của D bao phủ:

* **Downloader**: URL ngày/tháng; checksum đúng/sai/thiếu; tải → verify → unzip → xoá zip; chạy lại không gọi mạng; resume từ zip đã verify; checksum sai 3 lần thì báo lỗi; 404 bỏ qua; klines fallback sang file ngày; đích HDFS.
* **Replayer**: dry-run 1000 dòng đúng thứ tự; gộp nhiều file µs + ms; key = canonical symbol; side đúng; dòng hỏng và giá âm vào DLQ; symbol lấy từ tên file / thư mục / tham số; `rebase_time`; `--speed` và `--rate`; kiểm tra tham số.
* **Transforms**: `epoch_to_ms` cho s/ms/µs/ns/null; kiểu khớp `to_spark_schema(Trade)`; bronze archive parse lại qua `parse_trades` ra đúng dữ liệu; offset 0..999; luật validate và dedupe klines.
* **Jobs end-to-end**: bronze idempotent; chặn mất symbol khác và `--replace-dates`; **silver gộp stream + archive với 100 trade trùng → đúng 1.492 dòng, chạy 2 lần vẫn vậy**; quarantine 3 lý do; bảng bucketed 16 bucket; file silver được sắp xếp thật; `--dates`; lake rỗng; klines; profile.

### 7.2 Done-when trong implementation plan

| Tiêu chí | Kết quả |
|---|---|
| A4: `crypto backfill download --symbols BTCUSDT --kind trades --start 2025-09-01 --end 2025-09-02 --dest ./data/archive` tải, verify, unzip | ✅ 2 file, 410 MB CSV, khoảng 4 s; chạy lại: 0 request HTTP |
| A4: `crypto replay --path ./data/archive/... --speed 50 --dry-run` in đúng thứ tự | ✅ 26.980 trade trong khoảng 10 s, đúng thứ tự, khoảng 49× thời gian thực |
| A6: mọi job chạy local với dữ liệu fixture | ✅ |
| A6: integration test trên cluster (rows trong Cassandra, Parquet trên HDFS) | đợt 2: đã có `tests/integration/test_batch_layer.py`, pass trên lake `file://`; ⏳ chạy trên HDFS thật khi có cluster |
| A8: `docs/data.md` có số liệu thật | ✅ số liệu từ lần chạy thật local; ⏳ bộ checkpoint trên HDFS |

### 7.3 Chạy thật với dữ liệu Binance (laptop, `--local`, heap 1 GB mặc định)

| Bước | Dữ liệu | Thời gian |
|---|---|---|
| download trades | BTCUSDT 2025-09-01..02, 2 file, 410 MB CSV | ~4 s |
| download klines | BTCUSDT + ETHUSDT 1m, 2025-08..09, 4 file | ~2 s |
| replay full speed (dry-run) | 2.729.384 trades, 0 DLQ | 11,3 s |
| `batch_load_archive` trades | 5.325.712 rows → 2 partition ngày | 30,9 s |
| `batch_load_archive` klines | 175.680 rows → 61 partition ngày | 6,8 s |
| `batch_silver` (trades + klines + bucketed) | 0 invalid, 0 dup | 146,6 s |

| table | size | files |
|---|---|---|
| bronze_archive_trades | 121,1 MB | 2 |
| bronze_archive_klines | 14,0 MB | 91 |
| silver_trades | 51,6 MB | 2 |
| silver_klines | 9,0 MB | 61 |
| raw_archive_csv | 417,9 MB | 12 |

CSV → bronze Parquet: tỉ lệ **0,32**. Trades CSV → silver Parquet: tỉ lệ **0,13**. Klines đủ **1.440 nến
mỗi ngày**, xác nhận việc đổi µs → ms đúng trên dữ liệu thật.

---

## 8. Lỗi phát hiện trong lúc tự test (đã sửa, có journal)

1. **Sort bị mất khi ghi `partitionBy`.** Spark từ 3.4 tự chèn `Sort(date)`, mà sort này không ổn định nên làm
   mất thứ tự `symbol, event_ts`. Sửa: sort theo `date, symbol, event_ts`.
2. **OOM khi chạy silver trên 5,3 triệu dòng thật.** Nguyên nhân là job cache cả cột JSON raw chỉ để đếm số dòng.
   Sửa: chỉ cache DataFrame silver.
3. **Timestamp trong profile lệch +7h.** `collect()` đổi timestamp sang múi giờ của máy driver. Sửa: format
   chuỗi UTC ngay trong Spark.
4. `ALTER TABLE ... RECOVER PARTITIONS` lỗi khi thư mục bảng chưa tồn tại. Sửa: chỉ chạy lệnh này khi thư mục đã có.

---

## 9. Việc còn lại và điểm cần phối hợp

* **Cần cluster (A):** manifest đã sẵn (đợt 2). Khi cluster lên: `make deploy WITH_JOBS=1` (bật `batch-silver`
  theo giờ), chạy các bước trong [deploy/spark/backfill/README.md](deploy/spark/backfill/README.md), chạy
  `CRYPTO_BATCH_TEST_LAKE_ROOT=hdfs://hdfs-namenode.storage:8020/test/batch-<id> make test-integration`, rồi dán
  output `profile` vào mục 4 của `docs/data.md`. Manifest mới được kiểm tra bằng test (parse, tham số, template),
  **chưa** được apply lên Kubernetes thật.
* **Máy này không chạy được cluster:** ổ đĩa còn khoảng 5,8 GB (bộ checkpoint cần 15–20 GB CSV), Docker chưa bật,
  chưa cài `kind`. Cluster cần chạy trên máy khác của nhóm hoặc cloud.
* **Quarantine (đã sửa ở đợt 2, chờ duyệt):** `batch_silver` không còn ghi vào `quarantine/trades`; cần C xác
  nhận và cả nhóm duyệt thay đổi contract ở mục 0.5.
* **Contract cần bàn:** checkpoint yêu cầu klines cho 50 symbol, `conf/symbols.yaml` chỉ có 10. Muốn thêm cần PR
  mở rộng `symbols.yaml`, có tất cả owner duyệt.
* **Hive Metastore (B2.6):** khi có Metastore thì `silver.trades_bucketed` không cần đăng ký lại mỗi lần chạy.
* **Môi trường test:** `.venv` tạo bằng conda (Python 3.11.17), Spark chạy trên OpenJDK 21 vì máy không có
  Java 17; CI dùng Java 17.
* **Git:** đợt 1 nằm trong commit `e7f0a56` (đã merge qua PR #3). Thay đổi đợt 2 và file báo cáo này đang ở
  branch `batchdata_update2`, **chưa commit**.
* **Phần B2 của D** (gold `daily_stats`/`indicators`, thí nghiệm bucketing/pruning có số liệu) chưa làm, vì
  `AGENTS.md` yêu cầu ưu tiên checkpoint trước Part B.
