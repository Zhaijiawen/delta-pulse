"""盘口分析：买卖一档价差、±band% 区间深度、按名义价值模拟吃单的成交均价与滑点。

Hyperliquid l2Book 返回 {"coin", "time", "levels": [bids, asks]}，
每个档位是 {"px": "1448.8", "sz": "6.1797", "n": 3}；bids 按价格降序、asks 按价格升序排列，各 20 档。
"""

from __future__ import annotations

from typing import Any


def _walk(levels: list[tuple[float, float]], notional: float, mid: float, best: float, side: str) -> dict[str, Any]:
    """按顺序吃单，直到累计名义价值 >= notional。side='buy' 吃 asks，side='sell' 吃 bids。"""
    filled_cost = 0.0  # 累计成交名义价值（USD）
    filled_qty = 0.0   # 累计成交数量（币）
    used = 0
    for px, sz in levels:
        if px <= 0 or sz <= 0:
            continue
        level_cost = px * sz
        if filled_cost + level_cost >= notional:
            take = (notional - filled_cost) / px
            filled_qty += take
            filled_cost += take * px
            used += 1
            break
        filled_qty += sz
        filled_cost += level_cost
        used += 1

    out = {
        "vwap": None,
        "slip_vs_mid_bps": None,   # 相对中间价的滑点（正数 = 买贵 / 卖便宜），包含半个价差
        "slip_vs_best_bps": None,  # 相对最优挂单价的真实冲击滑点
        "filled_usd": round(filled_cost, 4),
        "complete": filled_cost >= notional - 1e-9,
        "levels_used": used,
    }
    if filled_qty > 0 and filled_cost > 0:
        vwap = filled_cost / filled_qty
        sign = 1.0 if side == "buy" else -1.0
        out["vwap"] = vwap
        if mid > 0:
            out["slip_vs_mid_bps"] = sign * (vwap - mid) / mid * 1e4
        if best > 0:
            out["slip_vs_best_bps"] = sign * (vwap - best) / best * 1e4
    return out


def analyze_book(book: dict[str, Any], sim_sizes: list[float], band_pct: float, store_levels: int = 0) -> dict[str, Any] | None:
    levels = book.get("levels") or []
    if len(levels) != 2:
        return None
    bids = [(float(l["px"]), float(l["sz"])) for l in levels[0]]
    asks = [(float(l["px"]), float(l["sz"])) for l in levels[1]]
    if not bids or not asks or bids[0][0] <= 0 or asks[0][0] <= 0:
        return None

    best_bid, best_ask = bids[0][0], asks[0][0]
    mid = (best_bid + best_ask) / 2.0
    band = band_pct / 100.0
    lower, upper = mid * (1 - band), mid * (1 + band)

    result: dict[str, Any] = {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "mid": mid,
        "spread_bps": (best_ask - best_bid) / mid * 1e4,
        "bid_depth": sum(px * sz for px, sz in bids if px >= lower),
        "ask_depth": sum(px * sz for px, sz in asks if px <= upper),
        "bid_levels": len(bids),
        "ask_levels": len(asks),
        "server_time": book.get("time"),
        "sim": {},
    }
    for size in sim_sizes:
        n = float(size)
        key = str(int(n)) if n.is_integer() else str(n)
        result["sim"][key] = {
            "buy": _walk(asks, n, mid, best_ask, "buy"),
            "sell": _walk(bids, n, mid, best_bid, "sell"),
        }
    if store_levels > 0:
        result["levels"] = [[{"px": px, "sz": sz} for px, sz in bids[:store_levels]],
                            [{"px": px, "sz": sz} for px, sz in asks[:store_levels]]]
    return result
