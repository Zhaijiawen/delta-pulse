"""HIP-3 公开盘口、成交与参考价格采集。"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sqlite3
import time

import httpx
import websockets

from .config import Config

log = logging.getLogger("delta_pulse.hip3")

SCHEMA = """
CREATE TABLE IF NOT EXISTS books (
 coin TEXT NOT NULL, server_ts INTEGER NOT NULL, received_ts INTEGER NOT NULL,
 bid REAL NOT NULL, ask REAL NOT NULL, levels_json TEXT NOT NULL,
 PRIMARY KEY(coin, server_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS trades (
 coin TEXT NOT NULL, ts INTEGER NOT NULL, tid INTEGER NOT NULL,
 received_ts INTEGER NOT NULL, side TEXT, px REAL NOT NULL, sz REAL NOT NULL,
 PRIMARY KEY(coin, ts, tid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS contexts (
 coin TEXT NOT NULL, observed_ts INTEGER NOT NULL, oracle REAL, mark REAL,
 funding REAL, premium REAL, open_interest REAL, day_volume REAL,
 PRIMARY KEY(coin, observed_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS stream_events (
 ts INTEGER NOT NULL, event TEXT NOT NULL, detail TEXT
);
"""


def millis() -> int:
    return int(time.time() * 1000)


def number(value):
    try:
        return float(value) if value is not None else None
    except (ValueError, TypeError):
        return None


class Writer:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.pending = {"books": [], "trades": [], "contexts": [], "stream_events": []}

    def flush(self):
        statements = {
            "books": "INSERT OR IGNORE INTO books VALUES (?,?,?,?,?,?)",
            "trades": "INSERT OR IGNORE INTO trades VALUES (?,?,?,?,?,?,?)",
            "contexts": "INSERT OR REPLACE INTO contexts VALUES (?,?,?,?,?,?,?,?)",
            "stream_events": "INSERT INTO stream_events VALUES (?,?,?)",
        }
        if any(self.pending.values()):
            with self.db:
                for table, rows in self.pending.items():
                    if rows:
                        self.db.executemany(statements[table], rows)
            for rows in self.pending.values():
                rows.clear()

    def event(self, event, detail=""):
        self.pending["stream_events"].append((millis(), event, detail))

    def close(self):
        self.flush()
        self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.db.close()


async def contexts(cfg: Config, writer: Writer):
    dexes = {}
    for coin in cfg.hip3_coins:
        dexes.setdefault(coin.split(":", 1)[0], set()).add(coin)
    async with httpx.AsyncClient(base_url=cfg.api_url, timeout=cfg.request_timeout_sec) as client:
        while True:
            for dex, wanted in dexes.items():
                try:
                    response = await client.post("/info", json={"type": "metaAndAssetCtxs", "dex": dex})
                    response.raise_for_status()
                    meta, values = response.json()
                    ts = millis()
                    found = set()
                    for asset, ctx in zip(meta["universe"], values):
                        coin = asset["name"]
                        if coin not in wanted or asset.get("isDelisted"):
                            continue
                        found.add(coin)
                        writer.pending["contexts"].append((
                            coin, ts, number(ctx.get("oraclePx")), number(ctx.get("markPx")),
                            number(ctx.get("funding")), number(ctx.get("premium")),
                            number(ctx.get("openInterest")), number(ctx.get("dayNtlVlm")),
                        ))
                    if wanted - found:
                        log.warning("HIP-3 未找到或已下架 %s", sorted(wanted - found))
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                    log.warning("HIP-3 行情刷新失败 dex=%s: %s", dex, exc)
            await asyncio.sleep(cfg.hip3_context_interval_sec)


async def stream(cfg: Config, writer: Writer):
    last_book = {}
    delay = 1
    while True:
        try:
            async with websockets.connect(cfg.hip3_ws_url, ping_interval=20, ping_timeout=20,
                                          open_timeout=cfg.request_timeout_sec, max_size=2**22) as ws:
                for coin in cfg.hip3_coins:
                    for kind in ("l2Book", "trades"):
                        await ws.send(json.dumps({"method": "subscribe",
                                                  "subscription": {"type": kind, "coin": coin}}))
                writer.event("connected")
                log.info("HIP-3 WebSocket 已连接，订阅 %s", cfg.hip3_coins)
                async for raw in ws:
                    delay = 1
                    try:
                        msg = json.loads(raw)
                        channel, data = msg.get("channel"), msg.get("data")
                        received = millis()
                        if channel == "l2Book" and isinstance(data, dict):
                            coin = data.get("coin")
                            now = time.monotonic()
                            if coin not in cfg.hip3_coins or now - last_book.get(coin, 0) < cfg.hip3_book_min_interval_sec:
                                continue
                            levels = data["levels"]
                            if len(levels) != 2 or not levels[0] or not levels[1]:
                                continue
                            bid, ask = float(levels[0][0]["px"]), float(levels[1][0]["px"])
                            if bid <= 0 or ask < bid:
                                continue
                            compact = [[[float(x["px"]), float(x["sz"])] for x in side[:5]] for side in levels]
                            writer.pending["books"].append((coin, int(data["time"]), received, bid, ask,
                                                             json.dumps(compact, separators=(",", ":"))))
                            last_book[coin] = now
                        elif channel == "trades" and isinstance(data, list):
                            for trade in data:
                                if trade.get("coin") in cfg.hip3_coins:
                                    writer.pending["trades"].append((
                                        trade["coin"], int(trade["time"]), int(trade["tid"]), received,
                                        trade.get("side"), float(trade["px"]), float(trade["sz"]),
                                    ))
                        elif channel == "error":
                            writer.event("subscription_error", str(data)[:500])
                            log.warning("HIP-3 订阅错误 %s", data)
                    except (ValueError, KeyError, TypeError, IndexError) as exc:
                        log.warning("HIP-3 消息格式异常 %s", exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            writer.event("disconnected", str(exc)[:500])
            log.warning("HIP-3 连接中断，%.0f 秒后重连 %s", delay, exc)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


async def flush_loop(writer: Writer):
    while True:
        await asyncio.sleep(1)
        writer.flush()


async def run(cfg: Config):
    writer = Writer(cfg.hip3_db_path)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    tasks = [asyncio.create_task(stream(cfg, writer)), asyncio.create_task(contexts(cfg, writer)),
             asyncio.create_task(flush_loop(writer)), asyncio.create_task(stop.wait())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        writer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(run(Config.load(args.config)))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
