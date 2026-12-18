"""采集器：一个周期内的全部动作 —— 市场映射、费率快照、脉冲事件、盘口与滑点模拟。"""

from __future__ import annotations

import hashlib
import logging
import time
from collections import defaultdict
from typing import Any

from .analytics import analyze_book
from .binance_spot import BinanceSpot
from .client import HLClient
from .config import Config
from .storage import Storage, _f

log = logging.getLogger("delta_pulse.collector")

MAIN_DEX = ""  # 主永续 dex 在 perpDexs 中返回 null，内部用空字符串表示


class Collector:
    def __init__(self, cfg: Config, client: HLClient, store: Storage):
        self.cfg, self.client, self.store = cfg, client, store
        self.cycle = 0
        self.perp_dexs: list[str] | None = None
        self._perp_dexs_cycle = -10**9
        # 现货映射（仅在成功拉取后替换；失败时沿用上一次结果并在日志中提示）
        self.spot_map: dict[str, list[dict[str, Any]]] = {}   # 基础资产名 -> [{pair, quote}]
        self.spot_ctx: dict[str, dict[str, Any]] = {}         # pair -> 行情
        self.spot_ok_ts: int | None = None
        self._markets_hash = None
        self._dead_dexs: set[str] = set()                   # 标的已全部下架的 dex
        self._dead_dex_assets: dict[str, list] = {}         # 仅用于 markets 表保留记录
        # 供心跳使用
        self.last_top: list[dict[str, Any]] = []
        self.last_watch_count = 0
        self._history_next: dict[tuple[str, str], float] = {}
        self.binance = BinanceSpot(cfg.binance_api_url, cfg.request_timeout_sec,
                                   cfg.binance_spot_symbols, cfg.binance_quote)

    def close(self) -> None:
        self.binance.close()

    # ------------------------------------------------------------------ 元数据
    def _refresh_perp_dexs(self) -> bool:
        if self.perp_dexs is not None and self.cycle - self._perp_dexs_cycle < self.cfg.perp_dexs_refresh_every:
            return True
        data = self.client.info({"type": "perpDexs"})
        if not isinstance(data, list):
            if self.perp_dexs is None:
                log.error("无法获取 perpDexs，且没有缓存")
                return False
            log.warning("perpDexs 刷新失败，沿用缓存 %s", self.perp_dexs)
            return True
        names = [MAIN_DEX if d is None else str(d.get("name", "")) for d in data]
        if MAIN_DEX not in names:
            names.insert(0, MAIN_DEX)
        if names != self.perp_dexs:
            log.info("永续 dex 列表: %s", names or [MAIN_DEX])
        self.perp_dexs = names
        self._perp_dexs_cycle = self.cycle
        return True

    def _fetch_perp_dex(self, dex: str, ts: int) -> list[dict[str, Any]] | None:
        """返回该 dex 全部永续的行情列表；失败返回 None。"""
        payload = {"type": "metaAndAssetCtxs"}
        if dex:
            payload["dex"] = dex
        data = self.client.info(payload)
        if not (isinstance(data, list) and len(data) == 2 and isinstance(data[0], dict)):
            return None
        meta, ctxs = data
        universe = meta.get("universe") or []
        assets = []
        for u, c in zip(universe, ctxs):
            assets.append({
                "dex": dex,
                "coin": str(u.get("name", "")),
                "sz_decimals": u.get("szDecimals"),
                "max_leverage": u.get("maxLeverage"),
                "only_isolated": int(bool(u.get("onlyIsolated"))),
                "is_delisted": int(bool(u.get("isDelisted"))),
                "funding": _f(c.get("funding")),
                "premium": _f(c.get("premium")),
                "oracle_px": _f(c.get("oraclePx")),
                "mark_px": _f(c.get("markPx")),
                "mid_px": _f(c.get("midPx")),
                "day_ntl_vlm": _f(c.get("dayNtlVlm")),
                "open_interest": _f(c.get("openInterest")),
                "ts": ts,
            })
        return assets

    def _fetch_spot(self, ts: int) -> bool:
        """
        现货索引转换：
          spotMeta.tokens[i] = {index, name, szDecimals, ...}      -> 按 index 建表
          spotMeta.universe[j] = {name: '@N' 或 'PURR/USDC', tokens: [基础资产index, 计价资产index]}
          spotAssetCtxs[k]    = {coin: 交易对名称, markPx, midPx, dayNtlVlm, ...}
        ctx 数量可能多于 universe（含已下架交易对），必须按 coin == universe.name 匹配，不能按位置对齐。
        """
        data = self.client.info({"type": "spotMetaAndAssetCtxs"})
        if not (isinstance(data, list) and len(data) == 2 and isinstance(data[0], dict)):
            return False
        meta, ctxs = data
        tokens = {int(t["index"]): t for t in meta.get("tokens", [])}
        ctx_by_name = {c.get("coin"): c for c in ctxs if isinstance(c, dict)}

        spot_map: dict[str, list[dict[str, Any]]] = defaultdict(list)
        spot_ctx: dict[str, dict[str, Any]] = {}
        for u in meta.get("universe", []):
            pair = str(u.get("name", ""))
            t = u.get("tokens") or []
            if len(t) != 2:
                continue
            b_idx, q_idx = (x["idx"] if isinstance(x, dict) else int(x) for x in t)
            base_tok, quote_tok = tokens.get(b_idx), tokens.get(q_idx)
            if not base_tok or not quote_tok:
                continue
            spot_map[base_tok["name"]].append({"pair": pair, "quote": quote_tok["name"], "sz_decimals": base_tok.get("szDecimals")})
            c = ctx_by_name.get(pair)
            if c:
                spot_ctx[pair] = {
                    "base": base_tok["name"],
                    "quote": quote_tok["name"],
                    "mark_px": _f(c.get("markPx")),
                    "mid_px": _f(c.get("midPx")),
                    "prev_day_px": _f(c.get("prevDayPx")),
                    "day_ntl_vlm": _f(c.get("dayNtlVlm")),
                }
        self.spot_map, self.spot_ctx, self.spot_ok_ts = dict(spot_map), spot_ctx, ts
        return True

    def _spot_for(self, coin: str, dex: str) -> tuple[int, str | None, str | None, str | None]:
        """返回 (has_spot, spot_pair, spot_quote, spot_alias)。只对主永续做精确同名匹配。"""
        if dex != MAIN_DEX:
            return 0, None, None, None
        exact = [p for p in self.spot_map.get(coin, []) if p["quote"] == "USDC"] or self.spot_map.get(coin, [])
        if exact:
            return 1, exact[0]["pair"], exact[0]["quote"], None
        # 变体匹配（仅提示，不是严格可对冲的配对）：
        #   现货 "U"+币名 是 Hyperliquid 的单位包装代币（UBTC / UETH / USOL ...），与主永续不是同一资产；
        #   永续 "k"+币名 是 1000 倍合约（kPEPE / kNEIRO ...），对应现货为原币名。
        wrapped = self.spot_map.get("U" + coin)
        if wrapped:
            return 0, None, None, f"U{coin}/{'/'.join(sorted({x['quote'] for x in wrapped}))}"
        if coin.startswith("k") and len(coin) > 1 and self.spot_map.get(coin[1:]):
            p = self.spot_map[coin[1:]]
            return 0, None, None, f"{coin[1:]}/{'/'.join(sorted({x['quote'] for x in p}))}"
        return 0, None, None, None

    def _study_pair(self, coin: str) -> str | None:
        base = self.cfg.study_spot_bases.get(coin)
        return next((p["pair"] for p in self.spot_map.get(base, [])
                     if p["quote"] == self.cfg.study_spot_quote), None)

    def _collect_history(self, assets: list[dict[str, Any]], now: int) -> None:
        for a in assets:
            dex, coin = a["dex"], a["coin"]
            if (a["is_delisted"] or coin in self.cfg.ignore
                    or coin not in self.cfg.study_spot_bases and coin not in self.cfg.binance_spot_symbols):
                continue
            key = (dex, coin)
            if time.monotonic() < self._history_next.get(key, 0):
                continue
            last = self.store.latest_funding_time(dex, coin)
            start = max(0, last - 2 * 3600000) if last is not None else max(
                0, now - self.cfg.funding_history_initial_hours * 3600000)
            success = False
            # 每次最多三页，长时间停机后下次继续从已保存的位置补齐。
            for _ in range(3):
                data = self.client.info({"type": "fundingHistory", "coin": coin,
                                         "startTime": start, "endTime": now})
                if not isinstance(data, list):
                    break
                rows = []
                for item in data:
                    if not isinstance(item, dict) or item.get("coin") != coin:
                        continue
                    try:
                        stamp = int(item["time"])
                        rate = _f(item.get("fundingRate"))
                    except (KeyError, TypeError, ValueError):
                        continue
                    if rate is not None and start <= stamp <= now:
                        rows.append((dex, coin, stamp, rate, _f(item.get("premium")), now))
                self.store.save_funding_history(rows)
                if len(data) < 500:
                    success = True
                    break
                if not rows or max(r[2] for r in rows) < start:
                    break
                start = max(r[2] for r in rows) + 1
            self._history_next[key] = time.monotonic() + (self.cfg.funding_history_every_sec if success else 60)
            if not success:
                log.warning("历史费率尚未补齐 coin=%s，下周期或稍后继续", coin)

    # ------------------------------------------------------------------ 周期
    def run_cycle(self) -> dict[str, Any]:
        self.cycle += 1
        cfg = self.cfg
        t_start = time.time()
        ts = int(t_start * 1000)
        hip3_round = self.cycle % max(1, cfg.hip3_poll_every) == 0
        book_round = self.cycle % max(1, cfg.book_every) == 0
        baseline_round = self.cycle % max(1, cfg.baseline_every) == 1  # 第 1 个周期即写基线

        summary: dict[str, Any] = {"dex_fetched": 0, "perp_assets": 0, "funding_rows": 0, "spot_rows": 0, "book_rows": 0,
                                   "book_targets": 0, "watched": 0, "new_events": 0}

        if not self._refresh_perp_dexs():
            return summary

        # 1) 各永续 dex 行情（主永续每周期；HIP-3 按 hip3_poll_every）
        #    空闲 dex 按配置复查，避免新标的长时间漏采
        assets: list[dict[str, Any]] = []
        for dex in self.perp_dexs or [MAIN_DEX]:
            if dex != MAIN_DEX and not hip3_round:
                continue
            recheck_every = max(1, cfg.dead_dex_recheck_every)
            if dex in self._dead_dexs and self.cycle % recheck_every != 0:
                continue
            got = self._fetch_perp_dex(dex, ts)
            if got is None:
                log.warning("metaAndAssetCtxs 失败，本周期跳过 dex=%r", dex)
                continue
            if not got or all(a["is_delisted"] for a in got):
                if dex not in self._dead_dexs:
                    log.info("dex=%r 的 %d 个标的已全部下架，之后每 %d 周期复查", dex, len(got), recheck_every)
                self._dead_dexs.add(dex)
                self._dead_dex_assets[dex] = got
                continue
            self._dead_dexs.discard(dex)
            self._dead_dex_assets.pop(dex, None)
            assets.extend(got)
            summary["dex_fetched"] += 1
        summary["perp_assets"] = len(assets)

        # 2) 现货映射与现货行情
        spot_ok = self._fetch_spot(ts)
        if not spot_ok:
            log.warning("spotMetaAndAssetCtxs 失败，沿用 %s 的现货映射", time.strftime("%H:%M:%S", time.localtime((self.spot_ok_ts or 0) / 1000)))

        if not assets:
            log.error("本周期没有拿到任何永续行情")
            return summary

        force = set(cfg.force_watch)
        ignore = set(cfg.ignore)
        thr = cfg.funding_threshold
        now = ts

        for a in assets:
            a["has_spot"], a["spot_pair"], a["spot_quote"], a["spot_alias"] = self._spot_for(a["coin"], a["dex"])
            funding = a["funding"]
            a["watched"] = int(
                a["coin"] not in ignore
                and not a["is_delisted"]
                and (
                    a["coin"] in force
                    or a["coin"] in cfg.study_spot_bases
                    or a["coin"] in cfg.binance_spot_symbols
                    or (funding is not None and abs(funding) >= thr)
                    or (a["has_spot"] and (a["day_ntl_vlm"] or 0) >= cfg.watch_min_volume_usd)
                )
            )
        watched = [a for a in assets if a["watched"]]
        summary["watched"] = len(watched)

        # 3) 费率快照行（关注标的每周期；其余每 baseline_every 周期）
        funding_rows = []
        for a in assets:
            if a["is_delisted"]:
                continue
            if not (a["watched"] or baseline_round):
                continue
            funding_rows.append((
                a["ts"], a["dex"], a["coin"], a["funding"], a["premium"], a["oracle_px"], a["mark_px"], a["mid_px"],
                a["day_ntl_vlm"], a["open_interest"], a["has_spot"], a["watched"],
            ))
        summary["funding_rows"] = len(funding_rows)

        # 4) 现货行情行：被映射到永续的交易对始终记录，其余只记录活跃交易对
        spot_rows = []
        if spot_ok:
            mapped_pairs = {a["spot_pair"] for a in assets if a["has_spot"]}
            for pair, c in self.spot_ctx.items():
                if pair in mapped_pairs or (c["day_ntl_vlm"] or 0) >= cfg.spot_min_volume_usd:
                    spot_rows.append((now, pair, c["base"], c["quote"], c["mark_px"], c["mid_px"], c["prev_day_px"], c["day_ntl_vlm"]))
        summary["spot_rows"] = len(spot_rows)

        # 5) markets 表：内容有变化才重写（费率等高频字段不进这张表；已下架 dex 也保留记录）
        for dead in self._dead_dex_assets.values():
            for a in dead:
                a["has_spot"], a["spot_pair"], a["spot_quote"], a["spot_alias"] = (0, None, None, None)
        market_rows = []
        for a in assets + [a for dead in self._dead_dex_assets.values() for a in dead]:
            market_rows.append((a["dex"], a["coin"], a["sz_decimals"], a["max_leverage"], a["only_isolated"], a["is_delisted"],
                                a["has_spot"], a["spot_pair"], a["spot_quote"], a["spot_alias"], int(bool(a["spot_alias"] and a["spot_alias"].startswith("U"))), now, now))
        h = hashlib.md5(repr([r[:-2] for r in market_rows]).encode()).hexdigest()
        if h != self._markets_hash and (spot_ok or self._markets_hash is None):
            self.store.upsert_markets(market_rows)
            self._markets_hash = h
            by_dex: dict[str, list[int]] = {}
            for r in market_rows:
                live = by_dex.setdefault(r[0] or "主永续", [0, 0, 0])
                live[0] += 1
                live[1] += 0 if r[5] else 1
                live[2] += r[6]
            log.info("市场映射 | " + " | ".join(f"{d}: 活跃 {v[1]}/{v[0]}, 同名现货 {v[2]}" for d, v in by_dex.items()))

        # 6) 盘口与滑点模拟：只对关注标的，按 |费率| 降序取前 max_book_targets 个
        book_rows = []
        external_rows = []
        if book_round:
            study = [a for a in watched if a["coin"] in cfg.study_spot_bases or a["coin"] in cfg.binance_spot_symbols]
            others = [a for a in watched if a["coin"] not in cfg.study_spot_bases and a["coin"] not in cfg.binance_spot_symbols]
            targets = study + sorted(others, key=lambda a: (-(abs(a["funding"] or 0)), -(a["day_ntl_vlm"] or 0)))[:cfg.max_book_targets]
            summary["book_targets"] = len(targets)
            for a in targets:
                coin = a["coin"]
                payload = {"type": "l2Book", "coin": coin}
                if a["dex"] != MAIN_DEX:
                    payload["dex"] = a["dex"]
                book = self.client.info(payload)
                perp_observed = int(time.time() * 1000)
                if not isinstance(book, dict):
                    log.warning("l2Book 无数据 coin=%s", coin)
                    continue
                self._book_rows_for(book, a["dex"], coin, "perp", coin, ts, book_rows)
                if coin in cfg.binance_spot_symbols:
                    external = self.binance.book(coin)
                    if external and abs(external[1] - perp_observed) > cfg.cross_max_lag_sec * 1000:
                        log.debug("跨平台盘口时间差超限 %s", coin)
                        external = None
                    if external:
                        symbol, observed, spot_book = external
                        try:
                            res = analyze_book(spot_book, cfg.sim_sizes_usd, cfg.depth_band_pct)
                            if res:
                                external_rows.append((
                                    ts, a["dex"], coin, "binance", symbol, cfg.binance_quote,
                                    perp_observed, observed, book.get("time"), res["best_bid"],
                                    res["best_ask"], res["mid"], res["spread_bps"], res["bid_depth"],
                                    res["ask_depth"], self.store.dumps(res["sim"]),
                                ))
                        except (KeyError, TypeError, ValueError):
                            log.warning("Binance 盘口数值异常 %s", symbol)
                study_pair = self._study_pair(coin) if coin in cfg.study_spot_bases else None
                pair = study_pair or a["spot_pair"]
                if pair and cfg.book_include_spot:
                    market = "spot_candidate" if study_pair and study_pair != a["spot_pair"] else "spot"
                    sbook = self.client.info({"type": "l2Book", "coin": pair})
                    if isinstance(sbook, dict):
                        self._book_rows_for(sbook, a["dex"], coin, market, pair, ts, book_rows)
                    else:
                        log.warning("现货 l2Book 无数据 pair=%s", pair)
        summary["book_rows"] = len(book_rows)

        # 7) 事件状态（每个周期都对全部标的设计，用于统计脉冲出现与持续时长）
        event_states = [(a["dex"], a["coin"], a["funding"], a["ts"]) for a in assets if not a["is_delisted"]]

        # 8) 落盘
        st = self.client.stats
        cycle_row = (
            now, int((time.time() - t_start) * 1000), summary["dex_fetched"], len(assets), len(watched),
            len(funding_rows), len(spot_rows), len(book_rows), summary["book_targets"],
            st["requests"], st["errors"], st["rate_deferred"],
        )
        summary["new_events"] = self.store.commit_cycle(cycle_row, funding_rows, spot_rows, book_rows, event_states, thr)
        self.store.save_external_books(external_rows)
        if external_rows:
            log.debug("跨平台盘口行 %d", len(external_rows))
        self._collect_history(assets, ts)

        self.last_top = sorted(assets, key=lambda a: -(abs(a["funding"] or 0)))[:5]
        self.last_watch_count = len(watched)
        return summary

    def _book_rows_for(self, book: dict[str, Any], dex: str, coin: str, market: str, pair: str, ts: int, out: list) -> None:
        cfg = self.cfg
        res = analyze_book(book, cfg.sim_sizes_usd, cfg.depth_band_pct, cfg.store_levels)
        if res is None:
            log.warning("盘口为空或格式异常 market=%s coin=%s", market, coin)
            return
        levels = res.pop("levels", None)
        out.append((
            ts, res["server_time"], dex, coin, market, pair,
            res["best_bid"], res["best_ask"], res["mid"], res["spread_bps"],
            res["bid_depth"], res["ask_depth"], res["bid_levels"], res["ask_levels"],
            self.store.dumps(res["sim"]),
            self.store.dumps(levels) if levels else None,
        ))
