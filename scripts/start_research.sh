#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs data
if [[ ! -x .venv/bin/python ]]; then
  python3 -m venv .venv
fi
.venv/bin/python -m pip install -r requirements.txt
nohup .venv/bin/python -u scripts/run_research.py --duration 604800 >> logs/research.out 2>&1 &
PID=$!
sleep 1
if ! kill -0 "$PID" 2>/dev/null; then
  echo "启动失败，请查看 logs/research.out" >&2
  exit 1
fi
echo "统一采集已启动，PID=$PID"
echo "日志 logs/research.out"
