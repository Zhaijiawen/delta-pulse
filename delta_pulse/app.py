"""守护进程主循环：调度、日志轮转、心跳、优雅退出。"""

from __future__ import annotations

import argparse
import logging
import logging.handlers
import os
import signal
import sys
import threading
import time

from . import __version__
from .client import HLClient
from .collector import Collector
from .config import Config
from .storage import Storage

log = logging.getLogger("delta_pulse.app")


def setup_logging(cfg: Config) -> None:
    os.makedirs(cfg.log_dir, exist_ok=True)
    root = logging.getLogger("delta_pulse")
    root.setLevel(logging.DEBUG)
    root.propagate = False
    fmt_file = logging.Formatter("%(asctime)s %(levelname)-7s %(name)-22s %(message)s")
    fmt_file.converter = time.gmtime  # 文件日志固定用 UTC，与按天轮转的文件名日期一致
    fmt_console = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")  # 控制台用服务器本地时间

    file_handler = logging.handlers.TimedRotatingFileHandler(
        os.path.join(cfg.log_dir, "delta_pulse.log"), when="midnight", backupCount=cfg.log_backup_days,
        encoding="utf-8", utc=True,
    )
    file_handler.setFormatter(fmt_file)
    file_handler.setLevel(logging.DEBUG)

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt_console)
    console.setLevel(getattr(logging, str(cfg.log_level).upper(), logging.INFO))

    root.addHandler(file_handler)
    root.addHandler(console)


def human_size(n: int | float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


def heartbeat(cfg: Config, store: Storage, client: HLClient, collector: Collector, cycles_ok: int, cycles_fail: int) -> None:
    counts = store.table_counts()
    top = " | ".join(
        f"{a['coin']} {a['funding']:+.4%}" + ("(现货)" if a["has_spot"] else "")
        for a in collector.last_top if a.get("funding") is not None
    ) or "无数据"
    st = client.stats
    cross_count, cross_ts = store.conn.execute("SELECT COUNT(*), MAX(ts) FROM external_spot_books").fetchone()
    log.info("跨平台盘口累计 %d | 最新 %s UTC", cross_count,
             time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(cross_ts / 1000)) if cross_ts else "-")
    log.info(
        "心跳 | 周期成功/失败 %d/%d | 关注标的 %d | 高费率 Top5: %s | 库大小 %s | 快照 费率=%d 盘口=%d 现货=%d 事件=%d | 请求 %d 错误 %d 限速跳过 %d | 最新采集 %s",
        cycles_ok, cycles_fail, collector.last_watch_count, top, human_size(store.db_size_bytes()),
        counts["funding_snapshots"], counts["book_snapshots"], counts["spot_snapshots"], counts["funding_events"],
        st["requests"], st["errors"], st["rate_deferred"],
        time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(collector.last_top[0]["ts"] / 1000)) if collector.last_top else "-",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="delta-pulse: Hyperliquid 资金费率套利调研 —— 只读数据采集")
    parser.add_argument("--config", help="JSON 配置文件路径（默认读取环境变量 DP_CONFIG）")
    parser.add_argument("--duration", type=float, default=0, help="运行指定秒数后退出（0 = 一直运行），用于试跑")
    parser.add_argument("--once", action="store_true", help="只执行一个采集周期后退出")
    args = parser.parse_args()

    cfg = Config.load(args.config)
    setup_logging(cfg)

    store = Storage(cfg.db_path)
    client = HLClient(cfg.api_url, cfg.request_timeout_sec, cfg.max_retries, cfg.min_request_gap_ms, cfg.rate_budget_per_min)
    collector = Collector(cfg, client, store)

    log.info("delta-pulse v%s 启动 | 配置来源: %s | 数据库: %s", __version__, cfg.source, os.path.abspath(cfg.db_path))
    log.info(
        "参数 | 轮询 %.0fs | HIP-3 每 %d 周期 | 费率阈值 %.4f%%/h | 盘口: 每 %d 周期最多 %d 个标的, 模拟 %s USD, 深度带 ±%.2f%% | 非关注快照每 %d 周期 | 限速预算 %d 权重/分",
        cfg.poll_interval_sec, cfg.hip3_poll_every, cfg.funding_threshold * 100, cfg.book_every, cfg.max_book_targets,
        cfg.sim_sizes_usd, cfg.depth_band_pct, cfg.baseline_every, cfg.rate_budget_per_min,
    )
    if cfg.force_watch:
        log.info("强制关注: %s", cfg.force_watch)
    if cfg.ignore:
        log.info("忽略: %s", cfg.ignore)
    if cfg.binance_spot_symbols:
        log.info("Binance 现货映射 %s | 计价 %s", cfg.binance_spot_symbols, cfg.binance_quote)

    stop = threading.Event()

    def _on_signal(signum, _frame):
        log.info("收到信号 %s，准备退出（等待当前周期结束）", signum)
        stop.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    cycles_ok = cycles_fail = 0
    t_start = time.time()
    try:
        while not stop.is_set():
            t0 = time.time()
            try:
                s = collector.run_cycle()
                cycles_ok += 1
                if s["new_events"]:
                    log.info("新开脉冲事件 %d 个（累计进行中/历史见 funding_events 表）", s["new_events"])
                log.debug(
                    "周期 #%d 完成 | dex %d | 永续标的 %d | 关注 %d | 费率行 %d | 现货行 %d | 盘口行 %d/%d | 耗时 %.1fs",
                    collector.cycle, s["dex_fetched"], s["perp_assets"], s["watched"], s["funding_rows"], s["spot_rows"],
                    s["book_rows"], s["book_targets"], time.time() - t0,
                )
                store.maybe_checkpoint(cfg.checkpoint_every_min)
                if collector.cycle % max(1, cfg.heartbeat_every) == 0:
                    heartbeat(cfg, store, client, collector, cycles_ok, cycles_fail)
            except Exception:  # 兜底：任何异常都不能让守护进程崩溃
                cycles_fail += 1
                log.exception("周期 #%d 发生未预期异常，已跳过", collector.cycle)

            if args.once:
                break
            if args.duration and time.time() - t_start >= args.duration:
                log.info("已达到 --duration %.0fs，退出", args.duration)
                break

            elapsed = time.time() - t0
            sleep = cfg.poll_interval_sec - elapsed
            if sleep < 0:
                log.warning("本周期耗时 %.1fs 超过轮询间隔 %.0fs，立即进入下一周期", elapsed, cfg.poll_interval_sec)
                sleep = 0
            stop.wait(sleep)
    finally:
        heartbeat(cfg, store, client, collector, cycles_ok, cycles_fail)
        log.info("delta-pulse 退出 | 周期成功/失败 %d/%d | 数据库 %s", cycles_ok, cycles_fail, human_size(store.db_size_bytes()))
        client.close()
        collector.close()
        store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
