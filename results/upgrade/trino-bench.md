Trung vị và chậm nhất của 7 lần chạy, sau 1 lần khởi động. Ngày silver: 2025-09-01.

| Query | Trung vị (ms) | Chậm nhất (ms) | Số dòng trả về |
|---|---|---|---|
| Nến 1h của một coin, 30 ngày (gold) | 354 | 379 | 724 |
| Nến 1m gộp thành 15m, 7 ngày (gold) | 336 | 389 | 686 |
| Ma trận tương quan mới nhất (gold) | 107 | 131 | 45 |
| Top mover theo ngày (gold) | 255 | 280 | 10 |
| VWAP theo giờ của một coin, một ngày (silver.trades) | 163 | 207 | 24 |
| Khối lượng mọi coin, một ngày (silver.trades) | 633 | 675 | 20 |

Trước và sau khi gộp file, trên cùng dữ liệu:

| Query | File trước | File sau | Trước (ms) | Sau (ms) |
|---|---|---|---|---|
| Đếm giao dịch theo coin (bronze.trades) | 71 | 1 | 185 | 76 |
| Đọc nội dung JSON (bronze.trades) | 71 | 1 | 500 | 1164 |
| Đếm nến theo coin (bronze.klines) | 71 | 1 | 183 | 72 |
