#!/usr/bin/env python3
"""把 SQLite 中的表导出为 CSV，便于用 Excel / pandas / Python 分析。

  python scripts/export_csv.py                       # 导出全部表到 exports/
  python scripts/export_csv.py --db data/delta_pulse.db --out exports
  python scripts/export_csv.py --tables funding_snapshots book_snapshots

book_snapshots 的 sim_json 会被展开成多列，例如 buy_500_vwap / buy_500_slip_vs_mid_bps / sell_1000_slip_vs_best_bps。
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sqlite3
import sys

ALL_TABLES = ["funding_snapshots", "funding_history", "funding_events", "book_snapshots", "external_spot_books", "spot_snapshots", "markets", "cycles"]


def export(conn: sqlite3.Connection, table: str, out_dir: str, expand_sim: bool) -> str:
    path = os.path.join(out_dir, f"{table}.csv")
    cur = conn.execute(f"SELECT * FROM {table}")
    names = [d[0] for d in cur.description]
    extra: list[str] = []
    if table == "book_snapshots" and expand_sim and "sim_json" in names:
        sim_keys = conn.execute("SELECT sim_json FROM book_snapshots LIMIT 2000").fetchall()
        sizes: list[str] = []
        for (s,) in sim_keys:
            if isinstance(s, str):
                try:
                    sizes.extend(json.loads(s).keys())
                except ValueError:
                    pass
        for size in sorted(set(sizes), key=lambda x: float(x)):
            for side in ("buy", "sell"):
                for metric in ("vwap", "slip_vs_mid_bps", "slip_vs_best_bps", "filled_usd", "complete", "levels_used"):
                    extra.append(f"{side}_{size}_{metric}")
    header = names + extra
    n = 0
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        for row in cur:
            row = list(row)
            if extra:
                try:
                    sim = json.loads(row[names.index("sim_json")]) if row[names.index("sim_json")] else {}
                except ValueError:
                    sim = {}
                for col in extra:
                    _, size, metric = col.split("_", 2)
                    side = col.split("_", 1)[0]
                    w_val = sim.get(size, {}).get(side, {})
                    row.append(w_val.get(metric) if isinstance(w_val, dict) else None)
            w.writerow(row)
            n += 1
    return f"{path} ({n} 行)"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="data/delta_pulse.db")
    ap.add_argument("--out", default="exports")
    ap.add_argument("--tables", nargs="*", default=ALL_TABLES)
    ap.add_argument("--no-expand", action="store_true", help="不展开 sim_json")
    args = ap.parse_args()

    if not os.path.exists(args.db):
        print(f"数据库不存在: {args.db}", file=sys.stderr)
        return 1
    os.makedirs(args.out, exist_ok=True)
    conn = sqlite3.connect(args.db)
    for t in args.tables:
        if t not in ALL_TABLES:
            ap.error(f"未知表: {t}")
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (t,)).fetchone():
            print(f"跳过不存在的表 {t}", file=sys.stderr)
            continue
        print(export(conn, t, args.out, not args.no_expand))
    return 0


if __name__ == "__main__":
    sys.exit(main())
