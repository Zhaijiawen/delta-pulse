#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f data/research.pid ]]; then
  echo "未找到统一采集 PID 文件"
  exit 1
fi
PID="$(cat data/research.pid)"
if [[ ! "$PID" =~ ^[0-9]+$ ]] || ! ps -p "$PID" -o args= | grep -F 'scripts/run_research.py' >/dev/null; then
  echo "PID 文件与运行进程不匹配" >&2
  exit 1
fi
kill -TERM "$PID"
echo "已请求停止，采集进程将提交当前数据后退出"
