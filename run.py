#!/usr/bin/env python3
"""delta-pulse 入口。

  python run.py --once                 # 跑一个周期（约 10~30 秒）验证接口与落盘
  python run.py --duration 60          # 前台试跑 60 秒
  python run.py --config config.json   # 使用配置文件长期运行
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from delta_pulse.app import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
