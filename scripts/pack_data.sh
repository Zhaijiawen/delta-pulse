#!/usr/bin/env bash
# 打包采集数据以便下载。会先做 WAL checkpoint，保证 db 文件完整，然后打包 数据库 + 日志（可选导出 CSV）。
#   bash scripts/pack_data.sh            # 仅打包 db + logs
#   bash scripts/pack_data.sh --csv      # 同时导出 CSV 再一起打包
set -euo pipefail
cd "$(dirname "$0")/.."

DB="${DP_DB_PATH:-data/delta_pulse.db}"
STAMP="$(date -u +%Y%m%d_%H%MZ)"
OUT="dist/delta_pulse_data_${STAMP}"
CSV=0
[[ "${1:-}" == "--csv" ]] && CSV=1

if [[ ! -f "$DB" ]]; then
  echo "数据库不存在: $DB" >&2
  exit 1
fi

# 把 WAL 内容合并进主库文件；对正在运行的采集进程安全（只读打包）
sqlite3 "$DB" "PRAGMA wal_checkpoint(TRUNCATE);" 2>/dev/null || \
  python3 - "$DB" <<'EOF'
import sqlite3, sys
sqlite3.connect(sys.argv[1], timeout=30).execute("PRAGMA wal_checkpoint(TRUNCATE)")
EOF

mkdir -p "$OUT" dist
cp "$DB" "$OUT/"
[[ -d logs ]] && cp -r logs "$OUT/"
[[ -f config.json ]] && cp config.json "$OUT/"

if [[ $CSV -eq 1 ]]; then
  python3 scripts/export_csv.py --db "$DB" --out "$OUT/csv"
fi

cat > "$OUT/README_DATA.txt" <<EOF
delta-pulse 采集数据包  $STAMP (UTC)
- delta_pulse.db      : SQLite 数据库，表说明见项目 README「字段映射」
- csv/                : (可选) 由 scripts/export_csv.py 导出的 CSV
- logs/               : 运行日志（UTC 时间）
- config.json         : 采集时的配置
EOF

tar czf "${OUT}.tar.gz" -C dist "$(basename "$OUT")"
rm -rf "$OUT"
SIZE="$(du -h "${OUT}.tar.gz" | cut -f1)"
echo "已生成 ${OUT}.tar.gz ($SIZE)"
echo "在本机执行下载:  scp user@server:$(pwd)/${OUT}.tar.gz ."
