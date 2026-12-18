"""SQLite 存储（WAL 模式）。所有写入按周期批量提交，控制磁盘占用。"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from typing import Any, Iterable

log = logging.getLogger("delta_pulse.storage")

SCHEMA = """
CREATE TABLE IF NOT EXISTS markets (
    dex             TEXT NOT NULL,          -- '' = 主永续；'xyz' 等 = HIP-3 dex
    coin            TEXT NOT NULL,          -- 永续名称（HIP-3 自带前缀，如 'xyz:AAPL'）
    sz_decimals     INTEGER,
    max_leverage    INTEGER,
    only_isolated   INTEGER,
    is_delisted     INTEGER,
    has_spot        INTEGER NOT NULL DEFAULT 0,   -- 是否存在同名（精确匹配）现货交易对
    spot_pair       TEXT,                   -- 现货交易对的接口名称（多为 '@N'，用于 l2Book）
    spot_quote      TEXT,                   -- 现货计价资产（USDC / USDH / USDT0 ...）
    spot_alias      TEXT,                   -- 仅有“变体”现货（如 UBTC、kPEPE 之于 PEPE）时记录提示，非严格对冲配对
    wrapped_spot_candidate INTEGER NOT NULL DEFAULT 0, -- UETH/UBTC/USOL 等包装现货候选，需人工评估
    first_seen_ts   INTEGER NOT NULL,
    updated_ts      INTEGER NOT NULL,
    PRIMARY KEY (dex, coin)
);

-- 永续费率快照：关注标的每周期一条，其余标的每 baseline_every 周期一条
CREATE TABLE IF NOT EXISTS funding_snapshots (
    ts              INTEGER NOT NULL,      -- 采集时间（毫秒）
    dex             TEXT NOT NULL,
    coin            TEXT NOT NULL,
    funding         REAL,                  -- 当前小时资金费率（小数，0.0005 = 0.05%/h）
    premium         REAL,                  -- 溢价（标记价相对预言机价）
    oracle_px       REAL,
    mark_px         REAL,
    mid_px          REAL,
    day_ntl_vlm     REAL,                  -- 24h 成交额（USD）
    open_interest   REAL,                  -- 持仓量（币数量）
    has_spot        INTEGER NOT NULL DEFAULT 0,
    watched         INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (ts, dex, coin)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_funding_coin ON funding_snapshots (dex, coin, ts);

-- 交易所公布的历史小时费率，时间为接口返回的结算时间。
CREATE TABLE IF NOT EXISTS funding_history (
    dex TEXT NOT NULL, coin TEXT NOT NULL, ts INTEGER NOT NULL,
    funding REAL NOT NULL, premium REAL, fetched_ts INTEGER NOT NULL,
    PRIMARY KEY (dex, coin, ts)
) WITHOUT ROWID;

-- 跨平台现货盘口，ts 与本轮 HL 盘口关联，接收时间单独保存。
CREATE TABLE IF NOT EXISTS external_spot_books (
    ts INTEGER NOT NULL, dex TEXT NOT NULL, coin TEXT NOT NULL,
    venue TEXT NOT NULL, symbol TEXT NOT NULL, quote TEXT NOT NULL,
    perp_observed_ts INTEGER NOT NULL, spot_observed_ts INTEGER NOT NULL,
    perp_server_ts INTEGER, best_bid REAL, best_ask REAL, mid REAL,
    spread_bps REAL, bid_depth REAL, ask_depth REAL, sim_json TEXT NOT NULL,
    PRIMARY KEY (ts, dex, coin, venue)
) WITHOUT ROWID;

-- 现货行情快照（高成交量交易对 + 所有被映射到永续的交易对）
CREATE TABLE IF NOT EXISTS spot_snapshots (
    ts              INTEGER NOT NULL,
    pair            TEXT NOT NULL,          -- 接口名称（'@N' 或 'PURR/USDC'）
    base            TEXT,                   -- 基础资产名称
    quote           TEXT,                   -- 计价资产
    mark_px         REAL,
    mid_px          REAL,
    prev_day_px     REAL,
    day_ntl_vlm     REAL,
    PRIMARY KEY (ts, pair)
) WITHOUT ROWID;

-- 资金费率脉冲事件：费率首次越过 ±阈值时开启，回落到阈值内时关闭
CREATE TABLE IF NOT EXISTS funding_events (
    id              INTEGER PRIMARY KEY,
    dex             TEXT NOT NULL,
    coin            TEXT NOT NULL,
    side            TEXT NOT NULL,          -- 'positive' / 'negative'
    threshold       REAL NOT NULL,
    start_ts        INTEGER NOT NULL,
    end_ts          INTEGER,                -- NULL = 进行中
    peak_funding    REAL NOT NULL,          -- 事件期间 |费率| 最大的那个带符号值
    peak_ts         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_open ON funding_events (dex, coin, end_ts);

-- 盘口快照与滑点模拟
CREATE TABLE IF NOT EXISTS book_snapshots (
    ts              INTEGER NOT NULL,
    server_time     INTEGER,                -- 交易所返回的盘口时间戳
    dex             TEXT NOT NULL,
    coin            TEXT NOT NULL,          -- 永续名称
    market          TEXT NOT NULL,          -- 'perp' / 'spot'
    pair            TEXT NOT NULL,          -- 实际请求 l2Book 用的名称
    best_bid        REAL,
    best_ask        REAL,
    mid             REAL,
    spread_bps      REAL,                   -- (ask - bid) / mid * 1e4
    bid_depth       REAL,                   -- mid*(1-band) 以内的买单名义价值（USD）
    ask_depth       REAL,                   -- mid*(1+band) 以内的卖单名义价值（USD）
    bid_levels      INTEGER,                -- 盘口返回的档位数
    ask_levels      INTEGER,
    sim_json        TEXT NOT NULL,          -- 各模拟仓位的成交均价/滑点，见 analytics.analyze_book
    levels_json     TEXT,                   -- 可选：前 N 档原始档位
    PRIMARY KEY (ts, dex, coin, market)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_book_coin ON book_snapshots (dex, coin, market, ts);

-- 每个采集周期的运行统计
CREATE TABLE IF NOT EXISTS cycles (
    ts              INTEGER PRIMARY KEY,
    duration_ms     INTEGER,
    perp_dexs       INTEGER,                -- 本周期成功拉取的 dex 数
    perp_assets     INTEGER,
    watched         INTEGER,
    funding_rows    INTEGER,
    spot_rows       INTEGER,
    book_rows       INTEGER,
    book_targets    INTEGER,
    requests        INTEGER,                -- 客户端累计
    errors          INTEGER,                -- 客户端累计
    rate_deferred   INTEGER                 -- 客户端累计（因限速预算被跳过的请求数）
);
"""


def _f(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


class Storage:
    def __init__(self, db_path: str):
        os.makedirs(os.path.dirname(os.path.abspath(db_path)) or ".", exist_ok=True)
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, timeout=30, isolation_level=None)  # 自动提交关闭，手动开事务
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA foreign_keys=OFF")
        self.conn.executescript(SCHEMA)
        market_cols = {r[1] for r in self.conn.execute("PRAGMA table_info(markets)")}
        if "wrapped_spot_candidate" not in market_cols:
            self.conn.execute("ALTER TABLE markets ADD COLUMN wrapped_spot_candidate INTEGER NOT NULL DEFAULT 0")
        # 重启后恢复进行中的脉冲事件
        self._open_events: dict[tuple[str, str, str], dict[str, Any]] = {}
        for r in self.conn.execute("SELECT * FROM funding_events WHERE end_ts IS NULL"):
            self._open_events[(r["dex"], r["coin"], r["side"])] = {"id": r["id"], "peak": r["peak_funding"], "peak_ts": r["peak_ts"]}
        self._last_checkpoint = time.time()

    # ------------------------------------------------------------------ 通用
    def checkpoint(self) -> None:
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self._last_checkpoint = time.time()

    def maybe_checkpoint(self, every_min: float) -> None:
        if time.time() - self._last_checkpoint >= every_min * 60:
            self.checkpoint()

    def close(self) -> None:
        try:
            self.checkpoint()
        except sqlite3.Error:
            log.warning("关闭时 checkpoint 失败", exc_info=True)
        self.conn.close()

    def db_size_bytes(self) -> int:
        total = 0
        for suffix in ("", "-wal", "-shm"):
            p = self.db_path + suffix
            try:
                total += os.path.getsize(p)
            except OSError:
                pass
        return total

    def latest_funding_time(self, dex: str, coin: str) -> int | None:
        return self.conn.execute(
            "SELECT MAX(ts) FROM funding_history WHERE dex=? AND coin=?", (dex, coin)
        ).fetchone()[0]

    def save_funding_history(self, rows: list[tuple]) -> None:
        if not rows:
            return
        with self.conn:
            self.conn.execute("BEGIN")
            self.conn.executemany(
                "INSERT OR REPLACE INTO funding_history (dex, coin, ts, funding, premium, fetched_ts) VALUES (?, ?, ?, ?, ?, ?)", rows
            )

    def save_external_books(self, rows: list[tuple]) -> None:
        if rows:
            with self.conn:
                self.conn.execute("BEGIN")
                self.conn.executemany(
                    "INSERT OR REPLACE INTO external_spot_books VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows
                )

    def table_counts(self) -> dict[str, int]:
        out = {}
        for t in ("funding_snapshots", "spot_snapshots", "book_snapshots", "funding_events", "markets", "cycles"):
            out[t] = self.conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        return out

    # ------------------------------------------------------------------ 写入
    def upsert_markets(self, rows: list[tuple]) -> int:
        if not rows:
            return 0
        self.conn.execute("BEGIN")
        self.conn.executemany(
            """INSERT INTO markets (dex, coin, sz_decimals, max_leverage, only_isolated, is_delisted,
                                    has_spot, spot_pair, spot_quote, spot_alias, wrapped_spot_candidate, first_seen_ts, updated_ts)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(dex, coin) DO UPDATE SET
                 sz_decimals=excluded.sz_decimals, max_leverage=excluded.max_leverage,
                 only_isolated=excluded.only_isolated, is_delisted=excluded.is_delisted,
                 has_spot=excluded.has_spot, spot_pair=excluded.spot_pair, spot_quote=excluded.spot_quote,
                 spot_alias=excluded.spot_alias, wrapped_spot_candidate=excluded.wrapped_spot_candidate, updated_ts=excluded.updated_ts""",
            rows,
        )
        self.conn.execute("COMMIT")
        return len(rows)

    def commit_cycle(
        self,
        cycle_row: tuple | None,
        funding_rows: list[tuple],
        spot_rows: list[tuple],
        book_rows: list[tuple],
        event_states: Iterable[tuple[str, str, float | None, int]],
        threshold: float,
    ) -> int:
        """在一个事务内写入本周期所有数据并更新脉冲事件。返回本周期新开的事件数。"""
        new_events = 0
        self.conn.execute("BEGIN")
        try:
            if funding_rows:
                self.conn.executemany(
                    """INSERT OR REPLACE INTO funding_snapshots
                       (ts, dex, coin, funding, premium, oracle_px, mark_px, mid_px, day_ntl_vlm, open_interest, has_spot, watched)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    funding_rows,
                )
            if spot_rows:
                self.conn.executemany(
                    """INSERT OR REPLACE INTO spot_snapshots
                       (ts, pair, base, quote, mark_px, mid_px, prev_day_px, day_ntl_vlm)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    spot_rows,
                )
            if book_rows:
                self.conn.executemany(
                    """INSERT OR REPLACE INTO book_snapshots
                       (ts, server_time, dex, coin, market, pair, best_bid, best_ask, mid, spread_bps,
                        bid_depth, ask_depth, bid_levels, ask_levels, sim_json, levels_json)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    book_rows,
                )
            for dex, coin, funding, ts in event_states:
                new_events += self._apply_event(dex, coin, funding, ts, threshold)
            if cycle_row:
                self.conn.execute(
                    """INSERT OR REPLACE INTO cycles
                       (ts, duration_ms, perp_dexs, perp_assets, watched, funding_rows, spot_rows, book_rows,
                        book_targets, requests, errors, rate_deferred)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    cycle_row,
                )
            self.conn.execute("COMMIT")
        except sqlite3.Error:
            self.conn.execute("ROLLBACK")
            log.exception("写入数据库失败，本周期数据丢弃")
            return 0
        return new_events

    def _apply_event(self, dex: str, coin: str, funding: float | None, ts: int, threshold: float) -> int:
        side = None
        if funding is not None:
            if funding >= threshold:
                side = "positive"
            elif funding <= -threshold:
                side = "negative"

        opened = 0
        for s in ("positive", "negative"):
            key = (dex, coin, s)
            open_ev = self._open_events.get(key)
            if open_ev is None:
                continue
            if s != side:
                self.conn.execute("UPDATE funding_events SET end_ts=? WHERE id=? AND end_ts IS NULL", (ts, open_ev["id"]))
                del self._open_events[key]
            elif funding is not None and abs(funding) > abs(open_ev["peak"]):
                self.conn.execute("UPDATE funding_events SET peak_funding=?, peak_ts=? WHERE id=?", (funding, ts, open_ev["id"]))
                open_ev["peak"], open_ev["peak_ts"] = funding, ts

        if side is not None:
            key = (dex, coin, side)
            if key not in self._open_events:
                cur = self.conn.execute(
                    """INSERT INTO funding_events (dex, coin, side, threshold, start_ts, end_ts, peak_funding, peak_ts)
                       VALUES (?, ?, ?, ?, ?, NULL, ?, ?)""",
                    (dex, coin, side, threshold, ts, funding, ts),
                )
                self._open_events[key] = {"id": cur.lastrowid, "peak": funding, "peak_ts": ts}
                opened = 1
        return opened

    # ------------------------------------------------------------------ 读取（供心跳 / 导出使用）
    def top_funding(self, since_ms: int, limit: int = 5) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """SELECT dex, coin, funding, day_ntl_vlm, has_spot FROM funding_snapshots
               WHERE ts >= ? ORDER BY ABS(funding) DESC LIMIT ?""",
            (since_ms, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def dump_table_csv(self, table: str, csv_path: str) -> int:
        import csv

        cur = self.conn.execute(f"SELECT * FROM {table}")
        names = [d[0] for d in cur.description]
        n = 0
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(names)
            for row in cur:
                w.writerow(row)
                n += 1
        return n

    def dumps(self, obj: Any) -> str:
        return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
