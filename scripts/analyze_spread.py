#!/usr/bin/env python3
"""比较两平台永续资金费及 Binance 到期合约基差。"""

import argparse
import bisect
import sqlite3
import statistics
from pathlib import Path

HOUR = 3600000


def readonly(path):
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)


def last_mid(conn, sql, params, ts):
    row = conn.execute(sql, (*params, ts)).fetchone()
    return row[1] if row and 0 <= ts - row[0] <= 120000 and row[1] and row[1] > 0 else None


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--hl-db", default="data/delta_pulse.db")
    ap.add_argument("--spread-db", default="data/carry_spread.db")
    ap.add_argument("--hours", type=int, nargs="+", default=[24, 48, 72])
    ap.add_argument("--notional", type=float, default=1000)
    ap.add_argument("--hl-fee-bps", type=float, default=4.5)
    ap.add_argument("--bn-fee-bps", type=float, default=5)
    ap.add_argument("--slippage-bps", type=float, default=0, help="两腿往返额外滑点假设")
    ap.add_argument("--pulse-bps-per-hour", type=float, default=5, help="结算区间平均费率差的关注阈值")
    args = ap.parse_args()
    if (min(args.hours) < 1 or args.notional <= 0
            or min(args.hl_fee_bps, args.bn_fee_bps, args.slippage_bps) < 0
            or args.pulse_bps_per_hour <= 0):
        ap.error("窗口和名义金额须为正，成本须非负")
    cost = 2 * (args.hl_fee_bps + args.bn_fee_bps) + args.slippage_bps
    with readonly(args.hl_db) as hl, readonly(args.spread_db) as bn:
        instruments = list(bn.execute("SELECT symbol,base,expiry FROM instruments WHERE kind='PERPETUAL'"))
        for symbol, coin, _ in instruments:
            print(f"\n{coin} 永续资金费差")
            h = list(hl.execute("SELECT ts,funding FROM funding_history WHERE dex='' AND coin=? ORDER BY ts", (coin,)))
            b = list(bn.execute("SELECT ts,rate FROM funding_history WHERE symbol=? ORDER BY ts", (symbol,)))
            if len(h) < 2 or len(b) < 2:
                print("  历史结算记录不足")
                continue
            hr = {(ts + HOUR // 2) // HOUR: rate for ts, rate in h}
            bt = [ts for ts, _ in b]
            interval = statistics.median(y - x for x, y in zip(bt, bt[1:]))
            if interval <= 0:
                continue
            spreads = []
            for (t0, _), (t1, rate) in zip(b, b[1:]):
                first, last = round(t0 / HOUR), round(t1 / HOUR)
                if last <= first or t1 - t0 > interval * 1.5 or any(k not in hr for k in range(first+1, last+1)):
                    continue
                spreads.append((rate - sum(hr[k] for k in range(first+1, last+1))) * 10000 / (last-first))
            if spreads:
                positive = sum(v >= args.pulse_bps_per_hour for v in spreads)
                negative = sum(v <= -args.pulse_bps_per_hour for v in spreads)
                print(f"  结算区间平均差 >= {args.pulse_bps_per_hour:g} bps/h {positive} 次，"
                      f"<= -{args.pulse_bps_per_hour:g} bps/h {negative} 次，"
                      f"最大绝对值 {max(abs(v) for v in spreads):.2f} bps/h")
            for hours in args.hours:
                net, reverse_net, basis_net, reverse_basis = [], [], [], []
                for end in sorted(hr):
                    start = end - hours
                    if any(k not in hr for k in range(start + 1, end + 1)):
                        continue
                    t0, t1 = start * HOUR, end * HOUR
                    i, j = bisect.bisect_right(bt, t0), bisect.bisect_right(bt, t1)
                    selected = b[i:j]
                    # 依据观察到的典型结算间隔筛除明显缺口。
                    if (not selected or i == 0 or bt[i] - bt[i-1] > interval * 1.5
                            or t1 - bt[j-1] > interval * 1.5
                            or any(bt[k] - bt[k-1] > interval * 1.5 for k in range(i+1, j))):
                        continue
                    diff = sum(rate for _, rate in selected) - sum(hr[k] for k in range(start+1, end+1))
                    net.append(args.notional * (diff - cost / 10000))
                    reverse_net.append(args.notional * (-diff - cost / 10000))
                    h0 = last_mid(hl, "SELECT ts,mid FROM book_snapshots WHERE dex='' AND coin=? AND market='perp' AND ts<=? ORDER BY ts DESC LIMIT 1", (coin,), t0)
                    h1 = last_mid(hl, "SELECT ts,mid FROM book_snapshots WHERE dex='' AND coin=? AND market='perp' AND ts<=? ORDER BY ts DESC LIMIT 1", (coin,), t1)
                    b0 = last_mid(bn, "SELECT ts,mid FROM books WHERE symbol=? AND kind='PERPETUAL' AND ts<=? ORDER BY ts DESC LIMIT 1", (symbol,), t0)
                    b1 = last_mid(bn, "SELECT ts,mid FROM books WHERE symbol=? AND kind='PERPETUAL' AND ts<=? ORDER BY ts DESC LIMIT 1", (symbol,), t1)
                    if all(v is not None for v in (h0, h1, b0, b1)):
                        basis = args.notional / h0 * ((h1-h0) - (b1-b0))
                        basis_net.append(net[-1] + basis)
                        reverse_basis.append(reverse_net[-1] - basis)
                if net:
                    print(f"  {hours}h 多 HL 空 Binance，资金费差扣假设成本 "
                          f"中位 {statistics.median(net):.2f} USD，窗口 {len(net)}")
                    print(f"    空 HL 多 Binance 资金费差扣假设成本中位 {statistics.median(reverse_net):.2f} USD")
                    if basis_net:
                        print(f"    含中价基差 {len(basis_net)} 窗口，中位 {statistics.median(basis_net):.2f} USD")
                        print(f"    反向含中价基差中位 {statistics.median(reverse_basis):.2f} USD")
                else:
                    print(f"  {hours}h 无足够连续记录")

        print("\nBinance 到期合约与现货入场基差")
        quarters = list(bn.execute("SELECT symbol,base,expiry FROM instruments WHERE kind IN ('CURRENT_QUARTER','NEXT_QUARTER')"))
        for symbol, base, expiry in quarters:
            values = []
            for ts, bid in bn.execute("SELECT ts,bid FROM books WHERE symbol=? AND kind IN ('CURRENT_QUARTER','NEXT_QUARTER') AND ts<? ORDER BY ts", (symbol, expiry)):
                spot = bn.execute("SELECT ts,ask FROM books WHERE symbol=? AND kind='spot' AND ts<=? ORDER BY ts DESC LIMIT 1",
                                  (base + "USDT", ts)).fetchone()
                if spot and ts - spot[0] <= 15000 and spot[1] and spot[1] > 0:
                    values.append((bid / spot[1] - 1) * 10000)
            if values:
                print(f"  {symbol} 买现货卖期货入场价差中位 {statistics.median(values):.2f} bps，样本 {len(values)}")
        print("\n窗口重叠。反向组合需反转资金费差并重新扣成本。估算按 USDT/USDC 等值，未计强平、借贷和资金占用。")
        print("结算间隔以历史中位数筛查，间隔变化时需人工核对。到期价差未扣费用或估算交割风险。")


if __name__ == "__main__":
    main()
