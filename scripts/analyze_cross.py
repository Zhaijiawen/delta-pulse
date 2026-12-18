#!/usr/bin/env python3
"""分析 Binance 现货与 Hyperliquid 永续的历史资金费和盘口。"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import statistics
from collections import defaultdict
from pathlib import Path

from analyze_carry import basis_windows, percentile, windows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default="data/delta_pulse.db")
    ap.add_argument("--notional", type=float, default=1000.0)
    ap.add_argument("--hours", type=int, nargs="+", default=[24, 48, 72])
    ap.add_argument("--perp-fee-bps", type=float, default=4.5, help="永续单次手续费假设")
    ap.add_argument("--spot-fee-bps", type=float, default=10, help="现货单次手续费假设，按账户修改")
    ap.add_argument("--slippage-bps", type=float, default=0, help="额外假设的两腿往返滑点")
    ap.add_argument("--max-lag-sec", type=float, default=15)
    ap.add_argument("--max-perp-age-sec", type=float, default=120, help="HL 盘口时间戳允许的最大年龄")
    args = ap.parse_args()
    if (args.notional <= 0 or any(h < 1 for h in args.hours) or args.max_lag_sec <= 0 or args.max_perp_age_sec <= 0
            or min(args.perp_fee_bps, args.spot_fee_bps, args.slippage_bps) < 0):
        ap.error("名义金额、窗口和时间差须为正，成本须非负")
    cost = 2 * (args.perp_fee_bps + args.spot_fee_bps) + args.slippage_bps
    uri = Path(args.db).resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='external_spot_books'").fetchone():
            ap.error("缺少跨平台盘口表，请先运行新版采集器")
        groups = defaultdict(list)
        for row in conn.execute(
            """SELECT e.dex,e.coin,e.symbol,e.quote,e.perp_observed_ts,e.spot_observed_ts,e.perp_server_ts,
                      p.mid,e.mid,p.sim_json,e.sim_json
               FROM external_spot_books e JOIN book_snapshots p
               ON p.ts=e.ts AND p.dex=e.dex AND p.coin=e.coin AND p.market='perp'
               WHERE e.venue='binance' AND e.quote='USDC' ORDER BY e.ts"""
        ):
            groups[(row[0], row[1])].append(row[2:])
        if not groups:
            print("没有跨平台配对盘口。请检查采集日志和 Binance 公开接口可用性。")
            return
        print(f"单腿 {args.notional:g} USD，假设往返成本 {cost:g} bps（含指定滑点）")
        print("资金费按永续空仓估算。基差按中价、等数量计算，未计资金占用和强平风险。")
        for (dex, coin), rows in sorted(groups.items()):
            mids, costs, valid = [], [], 0
            symbols = set()
            key = str(int(args.notional)) if args.notional.is_integer() else str(args.notional)
            for symbol, quote, pt, st, server_ts, pm, sm, perp_json, spot_json in rows:
                if (abs(pt - st) > args.max_lag_sec * 1000 or server_ts is None
                        or abs(pt - server_ts) > args.max_perp_age_sec * 1000
                        or not pm or not sm or pm <= 0 or sm <= 0):
                    continue
                valid += 1
                symbols.add(symbol)
                mids.append((max(pt, st), pm, sm, symbol))
                try:
                    p, s = json.loads(perp_json)[key], json.loads(spot_json)[key]
                    legs = [p["sell"], s["buy"], p["buy"], s["sell"]]
                    if all(x["complete"] for x in legs):
                        slip = sum(x["slip_vs_mid_bps"] for x in legs)
                        if math.isfinite(slip):
                            costs.append(slip)
                except (KeyError, TypeError, ValueError):
                    pass
            mids.sort()
            print(f"\n{coin} / {','.join(sorted(symbols)) or '-'} 有效配对 {valid}/{len(rows)}")
            print(f"  四腿即时往返滑点完整样本 {len(costs)}，中位 "
                  f"{statistics.median(costs):.2f} bps" if costs else "  无完整往返滑点样本")
            history = list(conn.execute(
                "SELECT ts,funding FROM funding_history WHERE dex=? AND coin=? ORDER BY ts", (dex, coin)))
            for hours in args.hours:
                sums = windows(history, hours)
                if not sums:
                    print(f"  {hours}h 无完整结算窗口")
                    continue
                carry = [args.notional * (r - cost / 10000) for r in sums]
                basis = basis_windows(history, mids, hours, args.notional, cost)
                print(f"  {hours}h 资金费扣假设成本 {len(carry)} 窗口，中位 {statistics.median(carry):.2f} USD")
                if basis:
                    print(f"    含基差 {len(basis)} 窗口，中位 {statistics.median(basis):.2f} USD，"
                          f"亏损占比 {sum(v < 0 for v in basis)/len(basis):.1%}，"
                          f"P10 {percentile(basis,.1):.2f} USD")
                else:
                    print("    无足够的窗口边界盘口")
    print("\n窗口相互重叠。滑点默认使用假设值，盘口统计未自动计入净额。两边报价按 USD/USDC 近似等值。")


if __name__ == "__main__":
    main()
