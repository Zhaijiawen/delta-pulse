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

mkdir -p "$OUT" dist
# 使用 SQLite 备份接口获取一致快照，采集器可以继续运行。
python3 - "$DB" "$OUT/$(basename "$DB")" <<'EOF'
import sqlite3, sys
from pathlib import Path
with sqlite3.connect(Path(sys.argv[1]).resolve().as_uri() + "?mode=ro", uri=True, timeout=30) as source:
    with sqlite3.connect(sys.argv[2]) as target:
        source.backup(target)
EOF
[[ -d logs ]] && cp -r logs "$OUT/"
[[ -f config.json ]] && cp config.json "$OUT/"

if [[ $CSV -eq 1 ]]; then
  python3 scripts/export_csv.py --db "$OUT/$(basename "$DB")" --out "$OUT/csv"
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
