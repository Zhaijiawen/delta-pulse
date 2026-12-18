#!/usr/bin/env python3
"""按历史小时费率统计固定名义价值的资金费窗口，并汇总双腿盘口。"""

from __future__ import annotations

import argparse
import bisect
import json
import math
import sqlite3
import statistics
from collections import defaultdict
from pathlib import Path

HOUR = 3_600_000


def hour_bucket(ts: int) -> int:
    return (ts + HOUR // 2) // HOUR


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[round((len(ordered) - 1) * p)]


def windows(rows: list[tuple[int, float]], hours: int) -> list[float]:
    """只累计连续的小时结算记录。结果为费率之和。"""
    buckets: dict[int, float] = {}
    for ts, rate in rows:
        bucket = hour_bucket(ts)
        if bucket in buckets:
            raise ValueError("同一小时存在多条结算记录，请核查数据")
        buckets[bucket] = rate
    result = []
    run = []
    previous = None
    for hour, rate in sorted(buckets.items()):
        if previous is not None and hour != previous + 1:
            run = []
        run.append(rate)
        if len(run) > hours:
            run.pop(0)
        if len(run) == hours:
            result.append(sum(run))
        previous = hour
    return result


def book_summary(conn: sqlite3.Connection, dex: str, coin: str, size: float) -> None:
    key = str(int(size)) if size.is_integer() else str(size)
    costs = []
    total = 0
    pairs = set()
    for perp, spot, pair in conn.execute(
        """SELECT p.sim_json, s.sim_json, s.pair FROM book_snapshots p
           JOIN book_snapshots s ON p.ts=s.ts AND p.dex=s.dex AND p.coin=s.coin
           WHERE p.dex=? AND p.coin=? AND p.market='perp'
           AND s.market IN ('spot', 'spot_candidate')""", (dex, coin)
    ):
        total += 1
        pairs.add(pair)
        try:
            p, s = json.loads(perp)[key]["sell"], json.loads(spot)[key]["buy"]
            if p["complete"] and s["complete"]:
                cost = p["slip_vs_mid_bps"] + s["slip_vs_mid_bps"]
                if math.isfinite(cost):
                    costs.append(cost)
        except (KeyError, TypeError, ValueError):
            continue
    median = round(statistics.median(costs), 2) if costs else "-"
    print(f"  {size:g} USD 买现货+卖永续 盘口配对 {total} 完整 {len(costs)} "
          f"滑点中位数 {median} bps 现货 {','.join(sorted(pairs)) or '-'}")


def paired_mids(conn: sqlite3.Connection, dex: str, coin: str) -> list[tuple[int, float, float, str]]:
    return list(conn.execute(
        """SELECT p.ts, p.mid, s.mid, s.pair FROM book_snapshots p
           JOIN book_snapshots s ON p.ts=s.ts AND p.dex=s.dex AND p.coin=s.coin
           WHERE p.dex=? AND p.coin=? AND p.market='perp'
           AND s.market IN ('spot', 'spot_candidate') AND p.mid>0 AND s.mid>0
           ORDER BY p.ts""", (dex, coin)
    ))


def basis_windows(rows: list[tuple[int, float]], mids: list[tuple[int, float, float, str]],
                  hours: int, notional: float, cost_bps: float) -> list[float]:
    """用结算前两分钟内的最近双腿中价估算基差损益。"""
    times = [r[0] for r in mids]
    rates = {hour_bucket(ts): rate for ts, rate in rows}
    result = []
    for end in sorted(rates):
        start = end - hours + 1
        if any(h not in rates for h in range(start, end + 1)):
            continue
        # 第一次结算前一小时入场，最后一次结算时退出。
        t0, t1 = start * HOUR - HOUR, end * HOUR
        i, j = bisect.bisect_right(times, t0) - 1, bisect.bisect_right(times, t1) - 1
        if i < 0 or j < 0 or t0 - times[i] > 120000 or t1 - times[j] > 120000:
            continue
        _, perp0, spot0, pair0 = mids[i]
        _, perp1, spot1, pair1 = mids[j]
        if pair0 != pair1:
            continue
        qty = notional / spot0
        basis_pnl = qty * ((spot1 - spot0) - (perp1 - perp0))
        funding = notional * sum(rates[h] for h in range(start, end + 1))
        result.append(funding + basis_pnl - notional * cost_bps / 10000)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="data/delta_pulse.db")
    parser.add_argument("--hours", type=int, nargs="+", default=[24, 48, 72])
    parser.add_argument("--notional", type=float, default=1000.0)
    parser.add_argument("--fee-bps", type=float, default=23,
                        help="两腿往返手续费，按单腿名义金额计，默认 23 bps")
    parser.add_argument("--slippage-bps", type=float, default=0,
                        help="假设两腿往返总滑点，bps，默认未计入")
    args = parser.parse_args()
    if any(h < 1 for h in args.hours) or args.notional <= 0 or min(args.fee_bps, args.slippage_bps) < 0:
        parser.error("窗口和名义金额须为正，成本须非负")
    uri = Path(args.db).resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='funding_history'").fetchone():
            parser.error("数据库没有 funding_history 表，请先运行新版采集器")
        groups = defaultdict(list)
        for dex, coin, ts, rate in conn.execute(
            "SELECT dex, coin, ts, funding FROM funding_history ORDER BY dex, coin, ts"
        ):
            groups[(dex, coin)].append((ts, rate))
        if not groups:
            print("没有历史费率。请先运行采集器。")
        print("资金费按持有永续空仓计算。净额仅扣假设手续费和滑点，不含基差、借贷及资金占用。")
        print(f"单腿名义金额 {args.notional:g} USD，往返假设成本 {args.fee_bps + args.slippage_bps:g} bps")
        for (dex, coin), rows in sorted(groups.items()):
            print(f"\n{coin} 结算记录 {len(rows)}")
            mids = paired_mids(conn, dex, coin)
            for h in args.hours:
                sums = windows(rows, h)
                if not sums:
                    print(f"  {h}h 无完整窗口")
                    continue
                net = [args.notional * (r - (args.fee_bps + args.slippage_bps) / 10000) for r in sums]
                print(f"  {h}h 窗口 {len(net)} 净额 P10/中位/P90 "
                      f"{percentile(net,.1):.2f}/{percentile(net,.5):.2f}/{percentile(net,.9):.2f} USD "
                      f"亏损占比 {sum(v < 0 for v in net)/len(net):.1%}")
                basis_net = basis_windows(rows, mids, h, args.notional, args.fee_bps + args.slippage_bps)
                if basis_net:
                    print(f"    含中价基差估算 {len(basis_net)} 窗口，"
                          f"中位 {statistics.median(basis_net):.2f} USD，"
                          f"亏损占比 {sum(v < 0 for v in basis_net)/len(basis_net):.1%}")
                else:
                    print("    无足够的边界盘口估算基差")
            for size in sorted({500.0, args.notional}):
                book_summary(conn, dex, coin, size)
    print("\n窗口相互重叠。盘口统计是单次入场滑点，未自动计入上面的假设成本。")


if __name__ == "__main__":
    main()
