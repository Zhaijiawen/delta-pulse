#!/usr/bin/env python3
"""研究 HIP-3 相对预言机偏离后的报价变化。"""

import argparse
import bisect
import sqlite3
import statistics
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


def equity_clock(ts):
    dt = datetime.fromtimestamp(ts / 1000, ET)
    day, minute = dt.weekday(), dt.hour * 60 + dt.minute
    if day == 5 or day == 6 and minute < 21 * 60 or day == 4 and minute >= 20 * 60:
        return "周末"
    if day == 6 or minute < 4 * 60 or minute >= 20 * 60:
        return "夜间"
    if minute < 9 * 60 + 30:
        return "盘前"
    if minute < 16 * 60:
        return "常规"
    return "盘后"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default="data/hip3_research.db")
    ap.add_argument("--threshold-bps", type=float, default=30)
    ap.add_argument("--fee-bps", type=float, default=0, help="单次吃单费率假设，默认未扣费")
    ap.add_argument("--context-age-sec", type=float, default=45)
    args = ap.parse_args()
    if args.threshold_bps <= 0 or args.fee_bps < 0 or args.context_age_sec <= 0:
        ap.error("阈值和行情有效期须为正，费用须非负")
    uri = Path(args.db).resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        coins = [r[0] for r in conn.execute("SELECT DISTINCT coin FROM books ORDER BY coin")]
        for coin in coins:
            contexts = list(conn.execute(
                "SELECT observed_ts,oracle FROM contexts WHERE coin=? AND oracle>0 ORDER BY observed_ts", (coin,)))
            times = [r[0] for r in contexts]
            results = defaultdict(list)
            previous_side, previous_ts = 0, None
            events = 0
            for ts, received, bid, ask in conn.execute(
                "SELECT server_ts,received_ts,bid,ask FROM books WHERE coin=? ORDER BY server_ts", (coin,)):
                i = bisect.bisect_right(times, received) - 1
                if i < 0 or received - times[i] > args.context_age_sec * 1000:
                    previous_side = 0
                    previous_ts = None
                    continue
                oracle = contexts[i][1]
                deviation = ((bid + ask) / 2 / oracle - 1) * 10000
                side = 1 if deviation >= args.threshold_bps else -1 if deviation <= -args.threshold_bps else 0
                gap = previous_ts is None or ts - previous_ts > 5000
                if side and side != previous_side and not gap:
                    events += 1
                    for seconds in (10, 30, 60, 300):
                        future = conn.execute(
                            """SELECT bid,ask FROM books WHERE coin=? AND server_ts>=? AND server_ts<=?
                               ORDER BY server_ts LIMIT 1""",
                            (coin, ts + seconds * 1000, ts + seconds * 1000 + 3000)).fetchone()
                        if future:
                            fb, fa = future
                            # 假设立即吃单入场与退出，均值回归方向。
                            gross = (bid - fa) / bid if side == 1 else (fb - ask) / ask
                            results[(equity_clock(ts), side, seconds)].append(gross * 10000 - 2 * args.fee_bps)
                previous_side, previous_ts = side, ts
            print(f"\n{coin} 偏离触发 {events} 次")
            for (session, side, seconds), values in sorted(results.items()):
                print(f"  {session} {'高于参考价' if side == 1 else '低于参考价'} {seconds}s "
                      f"样本 {len(values)} 净变动中位 {statistics.median(values):.2f} bps "
                      f"负值占比 {sum(v < 0 for v in values)/len(values):.1%}")
        print("\n时段按美东股票时钟划分，未扣节假日，商品交易时间需另核对。")
        print("参考价可能陈旧。报价模拟未计排队、滑点、资金费和成交量约束，不能推断挂单成交收益。")


if __name__ == "__main__":
    main()
