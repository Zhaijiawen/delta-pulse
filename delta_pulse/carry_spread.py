"""采集 Binance 永续、到期合约与现货公开行情。"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sqlite3
import threading
import time

import httpx

from .analytics import analyze_book
from .config import Config

log = logging.getLogger("delta_pulse.carry_spread")
HOUR = 3600000
SCHEMA = """
CREATE TABLE IF NOT EXISTS instruments (
 symbol TEXT PRIMARY KEY, base TEXT NOT NULL, quote TEXT NOT NULL,
 kind TEXT NOT NULL, expiry INTEGER, updated_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS books (
 ts INTEGER NOT NULL, base TEXT NOT NULL, symbol TEXT NOT NULL, kind TEXT NOT NULL,
 server_ts INTEGER, bid REAL, ask REAL, mid REAL, spread_bps REAL,
 bid_depth REAL, ask_depth REAL, sim_json TEXT NOT NULL,
 PRIMARY KEY(ts, symbol, kind)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_books_symbol ON books(symbol,kind,ts);
CREATE TABLE IF NOT EXISTS funding_snapshots (
 ts INTEGER NOT NULL, symbol TEXT NOT NULL, rate REAL, next_ts INTEGER,
 mark REAL, index_px REAL, PRIMARY KEY(ts,symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS funding_history (
 symbol TEXT NOT NULL, ts INTEGER NOT NULL, rate REAL NOT NULL, mark REAL,
 PRIMARY KEY(symbol,ts)
) WITHOUT ROWID;
"""


def millis():
    return int(time.time() * 1000)


def number(value):
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


class Collector:
    def __init__(self, cfg):
        self.cfg = cfg
        os.makedirs(os.path.dirname(os.path.abspath(cfg.carry_spread_db_path)), exist_ok=True)
        self.db = sqlite3.connect(cfg.carry_spread_db_path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.futures = httpx.Client(base_url=cfg.binance_futures_url, timeout=cfg.request_timeout_sec)
        self.spot = httpx.Client(base_url=cfg.binance_api_url, timeout=cfg.request_timeout_sec)
        self.blocked = {}
        self.instruments = []
        self.refresh_at = 0
        self.history_at = {}

    def get(self, venue, path, params=None):
        if time.monotonic() < self.blocked.get(venue, 0):
            return None
        client = self.futures if venue == "futures" else self.spot
        try:
            response = client.get(path, params=params)
            if response.status_code in (418, 429):
                try:
                    delay = max(60, float(response.headers.get("Retry-After", 60)))
                except ValueError:
                    delay = 60
                self.blocked[venue] = time.monotonic() + delay
                log.warning("%s 限频，暂停 %.0f 秒", venue, delay)
                return None
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("%s %s 请求失败 %s", venue, path, exc)
            self.blocked[venue] = time.monotonic() + 30
            return None

    def refresh(self):
        if time.monotonic() < self.refresh_at:
            return
        data = self.get("futures", "/fapi/v1/exchangeInfo")
        if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
            self.refresh_at = time.monotonic() + 60
            return
        found = []
        for item in data["symbols"]:
            base, kind = item.get("baseAsset"), item.get("contractType")
            if (base not in self.cfg.carry_bases or item.get("quoteAsset") != "USDT"
                    or item.get("status") != "TRADING"
                    or kind not in ("PERPETUAL", "CURRENT_QUARTER", "NEXT_QUARTER")):
                continue
            found.append((item["symbol"], base, "USDT", kind,
                          None if kind == "PERPETUAL" else int(item["deliveryDate"])))
        self.instruments = found
        with self.db:
            self.db.executemany("INSERT OR REPLACE INTO instruments VALUES (?,?,?,?,?,?)",
                                [(*r, millis()) for r in found])
        for base in self.cfg.carry_bases:
            if not any(r[1] == base and r[3] == "PERPETUAL" for r in found):
                log.warning("未找到 Binance USDT 永续 %s", base)
        self.refresh_at = time.monotonic() + 3600

    def book(self, base, symbol, kind):
        spot = kind == "spot"
        start = millis()
        data = self.get("spot" if spot else "futures", "/api/v3/depth" if spot else "/fapi/v1/depth",
                        {"symbol": symbol, "limit": 100})
        ts = (start + millis()) // 2
        if not isinstance(data, dict):
            return
        try:
            levels = [[{"px": p, "sz": q} for p, q in data[side]] for side in ("bids", "asks")]
            result = analyze_book({"levels": levels}, self.cfg.sim_sizes_usd, self.cfg.depth_band_pct)
            if not result or result["spread_bps"] < 0:
                return
            self.db.execute("INSERT OR REPLACE INTO books VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", (
                ts, base, symbol, kind, data.get("T") or data.get("E"), result["best_bid"],
                result["best_ask"], result["mid"], result["spread_bps"], result["bid_depth"],
                result["ask_depth"], json.dumps(result["sim"], separators=(",", ":"))))
            self.db.commit()
        except (KeyError, ValueError, TypeError):
            log.warning("盘口格式异常 %s", symbol)

    def history(self, symbol):
        if time.monotonic() < self.history_at.get(symbol, 0):
            return
        last = self.db.execute("SELECT MAX(ts) FROM funding_history WHERE symbol=?", (symbol,)).fetchone()[0]
        end = millis()
        start = max(0, last - 24 * HOUR) if last else end - self.cfg.funding_history_initial_hours * HOUR
        success = False
        for _ in range(3):
            data = self.get("futures", "/fapi/v1/fundingRate",
                            {"symbol": symbol, "startTime": start, "endTime": end, "limit": 1000})
            if not isinstance(data, list):
                break
            rows = []
            for row in data:
                try:
                    ts, rate = int(row["fundingTime"]), number(row["fundingRate"])
                    if row["symbol"] == symbol and start <= ts <= end and rate is not None:
                        rows.append((symbol, ts, rate, number(row.get("markPrice"))))
                except (KeyError, TypeError, ValueError):
                    continue
            with self.db:
                self.db.executemany("INSERT OR REPLACE INTO funding_history VALUES (?,?,?,?)", rows)
            if len(data) < 1000:
                success = True
                break
            if not rows:
                break
            start = max(r[1] for r in rows) + 1
        self.history_at[symbol] = time.monotonic() + (self.cfg.carry_history_every_sec if success else 60)

    def cycle(self):
        self.refresh()
        for base in self.cfg.carry_bases:
            self.book(base, base + "USDT", "spot")
        for symbol, base, _, kind, _ in self.instruments:
            self.book(base, symbol, kind)
            if kind == "PERPETUAL":
                data = self.get("futures", "/fapi/v1/premiumIndex", {"symbol": symbol})
                if isinstance(data, dict):
                    with self.db:
                        self.db.execute("INSERT OR REPLACE INTO funding_snapshots VALUES (?,?,?,?,?,?)", (
                            millis(), symbol, number(data.get("lastFundingRate")), data.get("nextFundingTime"),
                            number(data.get("markPrice")), number(data.get("indexPrice"))))
                self.history(symbol)

    def close(self):
        self.futures.close()
        self.spot.close()
        self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    cfg = Config.load(args.config)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    collector = Collector(cfg)
    try:
        while not stop.is_set():
            start = time.monotonic()
            try:
                collector.cycle()
                log.info("资金费差采集完成，合约数 %d", len(collector.instruments))
            except (sqlite3.Error, ValueError, KeyError, TypeError):
                log.exception("资金费差周期失败")
            stop.wait(max(0, cfg.carry_poll_sec - (time.monotonic() - start)))
    finally:
        collector.close()


if __name__ == "__main__":
    main()
