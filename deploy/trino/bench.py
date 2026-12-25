"""Latency of the queries this lake serves, and of bronze before and after file compaction. Read-only.

  kubectl -n query port-forward svc/trino 8089:8080 &
  python deploy/trino/bench.py --port 8089 --day 2025-09-01 [--runs 7] > results/upgrade/trino-bench.md

Before and after use Iceberg time travel around the last compaction: the same rows, only the file count differs.
"""

from __future__ import annotations

import argparse
import statistics
import time
from datetime import date

import trino

RECENT = "date >= (SELECT max(date) FROM lake.gold.{t}) - INTERVAL '{d}' DAY"


def queries(day: str) -> dict[str, str]:
    return {
        "Nến 1h của một coin, 30 ngày (gold)": (
            "SELECT ts, open, high, low, close, volume FROM lake.gold.indicators_1h WHERE symbol = 'BTC-USDT' AND "
            + RECENT.format(t="indicators_1h", d=30)
            + " ORDER BY ts"
        ),
        "Nến 1m gộp thành 15m, 7 ngày (gold)": (
            "SELECT floor(to_unixtime(ts) / 900) * 900 t, min_by(open, ts), "
            "max(high), min(low), max_by(close, ts), sum(volume) FROM lake.gold.indicators_1m "
            "WHERE symbol = 'BTC-USDT' AND " + RECENT.format(t="indicators_1m", d=7) + " GROUP BY 1 ORDER BY 1"
        ),
        "Ma trận tương quan mới nhất (gold)": (
            "SELECT * FROM lake.gold.correlations WHERE date = (SELECT max(date) FROM lake.gold.correlations)"
        ),
        "Top mover theo ngày (gold)": (
            "SELECT symbol, max_by(close, ts) / min_by(open, ts) - 1 c FROM lake.gold.indicators_1h WHERE "
            + RECENT.format(t="indicators_1h", d=1)
            + " GROUP BY 1 ORDER BY 2 DESC"
        ),
        "VWAP theo giờ của một coin, một ngày (silver.trades)": (
            "SELECT hour(event_time) h, sum(price * qty) / sum(qty), count(*) FROM lake.silver.trades "
            f"WHERE date = DATE '{day}' AND symbol = 'LTC-USDT' GROUP BY 1 ORDER BY 1"
        ),
        "Khối lượng mọi coin, một ngày (silver.trades)": (
            "SELECT symbol, side, sum(price * qty), count(*) FROM lake.silver.trades "
            f"WHERE date = DATE '{day}' GROUP BY 1, 2 ORDER BY 3 DESC"
        ),
    }


BRONZE = {
    "Đếm giao dịch theo coin (bronze.trades)": "SELECT key, count(*) FROM lake.bronze.trades {v} GROUP BY 1",
    "Đọc nội dung JSON (bronze.trades)": (
        "SELECT key, max(CAST(json_extract_scalar(value, '$.price') AS double)) FROM lake.bronze.trades {v} GROUP BY 1"
    ),
    "Đếm nến theo coin (bronze.klines)": "SELECT key, count(*) FROM lake.bronze.klines {v} GROUP BY 1",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8089)
    parser.add_argument("--day", type=date.fromisoformat, required=True, help="a full day in silver.trades")
    parser.add_argument("--runs", type=int, default=7)
    args = parser.parse_args()
    cursor = trino.dbapi.connect(host="localhost", port=args.port, user="bench").cursor()

    def rows(sql: str) -> list:
        cursor.execute(sql)
        return cursor.fetchall()

    def measure(sql: str) -> tuple[float, float, int]:
        rows(sql)  # warm-up: JIT and metadata
        took = []
        for _ in range(args.runs):
            start = time.perf_counter()
            out = rows(sql)
            took.append(1000 * (time.perf_counter() - start))
        return statistics.median(took), max(took), len(out)

    print(f"Trung vị và chậm nhất của {args.runs} lần chạy, sau 1 lần khởi động. Ngày silver: {args.day}.\n")
    print("| Query | Trung vị (ms) | Chậm nhất (ms) | Số dòng trả về |\n|---|---|---|---|")
    for name, sql in queries(str(args.day)).items():
        median, worst, n = measure(sql)
        print(f"| {name} | {median:.0f} | {worst:.0f} | {n} |", flush=True)

    print("\nTrước và sau khi gộp file, trên cùng dữ liệu:\n")
    print("| Query | File trước | File sau | Trước (ms) | Sau (ms) |\n|---|---|---|---|---|")
    for name, sql in BRONZE.items():
        table = name[name.index("(") + 1 : -1].split(".")[1]
        found = rows(
            f"SELECT s.parent_id, s.snapshot_id, p.summary['total-data-files'], s.summary['total-data-files'] "
            f'FROM lake.bronze."{table}$snapshots" s JOIN lake.bronze."{table}$snapshots" p '
            "ON p.snapshot_id = s.parent_id WHERE s.operation = 'replace' "
            "ORDER BY CAST(p.summary['total-data-files'] AS bigint) DESC LIMIT 1"
        )
        if not found:
            print(f"| {name} | chưa có lần gộp nào còn snapshot | | | |")
            continue
        before, after, files_before, files_after = found[0]
        old, new = (measure(sql.format(v=f"FOR VERSION AS OF {v}")) for v in (before, after))
        print(f"| {name} | {files_before} | {files_after} | {old[0]:.0f} | {new[0]:.0f} |", flush=True)


if __name__ == "__main__":
    main()
