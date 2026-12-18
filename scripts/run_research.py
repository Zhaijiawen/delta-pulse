#!/usr/bin/env python3
"""统一管理资金费、跨平台基差与 HIP-3 数据流。"""

import argparse
import fcntl
import json
import logging
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config")
    parser.add_argument("--duration", type=int, default=604800, help="运行秒数，默认七天")
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("duration 必须大于 0")
    root = Path(__file__).resolve().parent.parent
    os.chdir(root)
    Path("data").mkdir(exist_ok=True)
    lock = open("data/research.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("已有统一采集进程运行")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("research")
    pid_file = Path("data/research.pid")
    pid_file.write_text(str(os.getpid()) + "\n")
    manifest = Path("data/research_run.json")
    run_info = {"started_utc": datetime.now(timezone.utc).isoformat(), "duration_sec": args.duration}
    manifest.write_text(json.dumps(run_info, indent=2))
    stopping = False

    def stop(_sig, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    cfg = args.config or ("config.json" if Path("config.json").exists() else None)
    config_args = ["--config", cfg] if cfg else []
    children = []
    result = 0
    try:
        children.append(subprocess.Popen([sys.executable, "-u", "run.py", *config_args,
                                          "--duration", str(args.duration)]))
        children.append(subprocess.Popen([sys.executable, "-u", "-m", "delta_pulse.hip3_stream", *config_args]))
        children.append(subprocess.Popen([sys.executable, "-u", "-m", "delta_pulse.carry_spread", *config_args]))
        deadline = time.monotonic() + args.duration
        log.info("统一采集启动 PID=%d，运行 %d 秒", os.getpid(), args.duration)
        while not stopping and time.monotonic() < deadline:
            for child in children:
                code = child.poll()
                if code is not None:
                    if code != 0 or time.monotonic() < deadline - 5:
                        log.error("采集子进程 %d 已退出，状态 %d", child.pid, code)
                        result = 1
                    stopping = True
            if not stopping:
                time.sleep(1)
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        until = time.monotonic() + 45
        for child in children:
            try:
                child.wait(timeout=max(0.1, until - time.monotonic()))
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        pid_file.unlink(missing_ok=True)
        run_info["ended_utc"] = datetime.now(timezone.utc).isoformat()
        run_info["exit_status"] = result
        manifest.write_text(json.dumps(run_info, indent=2))
        lock.close()
        log.info("统一采集已停止")
    return result


if __name__ == "__main__":
    sys.exit(main())
