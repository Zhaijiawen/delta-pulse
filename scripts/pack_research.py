#!/usr/bin/env python3
"""为两份 SQLite 数据库生成一致性备份并打包。"""

import json
import os
import shutil
import sqlite3
import sys
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from delta_pulse.config import Config


def main():
    os.chdir(ROOT)
    config_path = "config.json" if Path("config.json").exists() else None
    cfg = Config.load(config_path)
    sources = [(Path(cfg.db_path), "delta_pulse.db"), (Path(cfg.hip3_db_path), "hip3_research.db"),
               (Path(cfg.carry_spread_db_path), "carry_spread.db")]
    for source, _ in sources:
        if not source.is_file():
            sys.exit(f"数据库不存在，请先启动统一采集 {source}")
    dist = Path("dist")
    dist.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SZ")
    name = f"delta_pulse_research_{stamp}"
    with tempfile.TemporaryDirectory(dir=dist) as tmp:
        folder = Path(tmp) / name
        folder.mkdir()
        for source, target in sources:
            with sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=30) as src:
                with sqlite3.connect(folder / target) as dst:
                    src.backup(dst)
        (folder / "config.json").write_text(json.dumps(cfg.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        if Path("data/research_run.json").is_file():
            shutil.copy2("data/research_run.json", folder / "research_run.json")
        logs = Path(cfg.log_dir)
        if logs.is_dir():
            (folder / "logs").mkdir()
            for path in logs.iterdir():
                if path.is_file():
                    try:
                        shutil.copy2(path, folder / "logs" / path.name)
                    except FileNotFoundError:
                        pass
        (folder / "README_DATA.txt").write_text(
            f"采集包 {stamp} UTC\ndelta_pulse.db 为资金费和跨平台盘口。\n"
            "hip3_research.db 为 HIP-3 盘口、成交和参考价格。\n"
            "carry_spread.db 为 Binance 永续、现货和到期合约数据。\n"
            "数据库分别通过 SQLite 备份接口生成。\n", encoding="utf-8")
        archive = dist / f"{name}.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(folder, arcname=name)
    print(f"已生成 {archive.resolve()}")


if __name__ == "__main__":
    main()
