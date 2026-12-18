# delta-pulse

## 统一运行七天研究

在服务器更新仓库后，先停止旧的采集进程，再运行

```bash
cd ~/delta-pulse
git pull --ff-only origin main
bash scripts/start_research.sh
```

启动脚本安装依赖，后台运行资金费采集、跨平台价差采集和 HIP-3 数据流，默认七天后停止。已有数据库会继续写入。通过以下命令查看日志或提前停止

```bash
tail -f logs/research.out
bash scripts/stop_research.sh
```

采集结束后打包

```bash
bash scripts/pack_research.sh
ls -lh dist/*research*.tar.gz
```

打包时也可以继续运行采集。脚本分别备份三个数据库，压缩包位于 `dist/`。下载整个压缩包即可。若启动或采集失败，查看 `logs/research.out`。任一子进程异常退出时，管理进程会停止其余采集。

HIP-3 默认订阅 NVDA、TSLA、SP500、GOLD、CL。盘口每币最多每秒保存一次前五档，逐笔成交单独保存，预言机和标记价格通过公开行情每 15 秒读取。预言机的时间为本地观测时间，无法据此确认外部市场价格的新鲜度。没有独立的美股行情源，需结合外部参考价格核对偏离。

可在项目目录分析

```bash
.venv/bin/python scripts/analyze_cross.py --db data/delta_pulse.db
.venv/bin/python scripts/analyze_hip3.py --db data/hip3_research.db --threshold-bps 30
```

HIP-3 分析按参考价偏离统计未来报价变化，可通过 `--fee-bps` 指定单次吃单费用。默认费用为零。盘口快照无法还原挂单排队与实际成交，时段标签仅按美东股票时钟划分，未计节假日。

### 资金费差与到期基差

第三项采集在 `carry_spread.db` 保存 Binance USDⓈ-M 永续的资金费历史、盘口及现货盘口。存在交易中的季度合约时同时记录其盘口和到期时间。默认研究 BTC、ETH、SOL，可用 `carry_bases` 修改。通过公开接口采集，无需账户密钥。公开历史费率的结算间隔可能变化。

```bash
.venv/bin/python scripts/analyze_spread.py --hl-db data/delta_pulse.db --spread-db data/carry_spread.db
```

分析输出两个方向的资金费差，按实际结算时间汇总，并在边界盘口可用时估算中价基差。费用参数为假设值，使用 `--hl-fee-bps`、`--bn-fee-bps` 和 `--slippage-bps` 调整。季度合约仅报告买现货卖期货的入场价差。借币利率及可借数量未采集，反向现货组合需另外核实。

已在运行旧版统一采集时，更新代码后需停止并重新启动管理进程才能启动新增模块。数据库会保留，七天计时从重启开始。

Hyperliquid 资金费率套利**前期调研**用的只读数据采集与盘口深度评估脚本。

- 只调用公开的 `POST /info` 接口，**不含任何下单、撤单、划转逻辑**，不需要私钥。
- 单进程 Python 守护程序，依赖仅 `httpx`；SQLite（WAL）落盘；自带超时、指数退避重试、按权重的限速和异常兜底，单次网络抖动不会让进程退出。
- 适合在 Linux 服务器上用 systemd 常驻运行 48～72 小时，然后打包下载分析。

> 本项目只做数据采集与可行性评估，不构成任何投资建议。

---

## 1. 采集什么

| 目标 | 采集方式 | 落在哪张表 |
|---|---|---|
| 资金费率脉冲的频率 / 峰值 / 持续时长 | 每个周期拉全部永续 dex 的行情；关注标的每周期一条快照，其余每 N 周期一条基线快照；费率首次越过 ±阈值记为事件开始，回落记为结束，期间记录峰值 | `funding_snapshots`、`funding_events` |
| 哪些标的同时有现货和永续 | 现货 `tokens` 索引 → 交易对 → 与永续名称精确匹配；另记录“变体”现货作提示 | `markets`、`spot_snapshots` |
| 几百美金名义价值的滑点 / 价差 / 深度 | 对关注标的抓 `l2Book`，计算买卖一档价差、mid ±0.5% 深度、模拟 $500 / $1,000 吃单的成交均价与滑点；有同名现货时同时抓现货盘口 | `book_snapshots` |
| 运行状态 | 每周期耗时、行数、请求 / 错误 / 限速跳过计数 | `cycles` |

**关注标的**的定义（满足任一，且未下架、不在 `ignore` 中）：

1. `|funding| >= funding_threshold`（默认 0.0005，即 0.05%/小时）；
2. 有同名现货交易对，且永续 24h 成交额 ≥ `watch_min_volume_usd`（默认 500 万）；
3. 在 `force_watch` 列表中。

盘口只对关注标的抓取，按 `|费率|` 降序最多取 `max_book_targets` 个，避免对全市场无差别高频请求。

---

## 2. 目录结构

```
delta-pulse/
├── run.py                     # 入口：python run.py --config config.json
├── config.example.json        # 配置模板（复制为 config.json 后修改）
├── requirements.txt           # 仅 httpx
├── delta_pulse/
│   ├── app.py                 # 主循环、日志轮转、心跳、信号处理
│   ├── config.py              # 默认值 < config.json < 环境变量 DP_*
│   ├── client.py              # Info API 客户端：超时 / 重试 / 权重限速
│   ├── collector.py           # 周期采集：市场映射、费率快照、事件、盘口
│   ├── analytics.py           # 盘口分析：价差、深度、模拟滑点
│   └── storage.py             # SQLite WAL 建表与写入
├── scripts/
│   ├── export_csv.py          # 导出 CSV（book_snapshots 的滑点 JSON 会展开成列）
│   └── pack_data.sh           # checkpoint + 打包 db / 日志 / 配置（可选 CSV）
├── deploy/
│   └── delta-pulse.service    # systemd 单元模板
├── data/delta_pulse.db        # 运行后生成（已 gitignore）
└── logs/delta_pulse.log       # 运行后生成，按天轮转（UTC）
```

---

## 3. 在服务器上部署

下面以 Ubuntu/Debian 为例，假设部署到 `/opt/delta-pulse`，运行用户 `ubuntu`。请把代码传到服务器（`git clone` 或 `scp`）。

### 3.1 安装依赖

```bash
sudo apt update && sudo apt install -y python3 python3-venv
sudo mkdir -p /opt/delta-pulse && sudo chown ubuntu:ubuntu /opt/delta-pulse
# 把代码放到 /opt/delta-pulse 后：
cd /opt/delta-pulse
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp config.example.json config.json
```

确认服务器能访问接口并时间同步（时间戳用于对齐费率与盘口）：

```bash
curl -s -X POST https://api.hyperliquid.xyz/info -H 'Content-Type: application/json' -d '{"type":"perpDexs"}' | head -c 200
timedatectl | grep -i synchronized      # 应为 "synchronized: yes"
```

### 3.2 前台试跑 1 分钟

```bash
cd /opt/delta-pulse
.venv/bin/python run.py --config config.json --once          # 先跑 1 个周期（约 5~15 秒）
.venv/bin/python run.py --config config.json --duration 60   # 前台跑 60 秒，观察心跳
```

应看到类似输出：

```
INFO  永续 dex 列表: ['', 'xyz', 'flx', ...]
INFO  市场映射 | 主永续: 活跃 179/235, 同名现货 8 | xyz: 活跃 133/156, 同名现货 0 | ...
INFO  新开脉冲事件 N 个
INFO  心跳 | 周期成功/失败 1/0 | 关注标的 13 | 高费率 Top5: xyz:EWY -0.2627% | ... | 库大小 225.1KB | 快照 费率=371 盘口=17 现货=13 事件=9 | 请求 30 错误 0 限速跳过 0 | ...
```

快速抽查落盘数据：

```bash
.venv/bin/python - <<'EOF'
import sqlite3
c = sqlite3.connect("data/delta_pulse.db")
print(c.execute("select count(*), sum(watched) from funding_snapshots").fetchone())
print(c.execute("select dex, coin, market, spread_bps, bid_depth, ask_depth from book_snapshots limit 5").fetchall())
print(c.execute("select coin, side, round(peak_funding*100,4) from funding_events").fetchall())
EOF
```

### 3.3 systemd 常驻运行

```bash
# 按需修改 deploy/delta-pulse.service 中的 User 和路径后安装
sudo cp deploy/delta-pulse.service /etc/systemd/system/delta-pulse.service
sudo sed -i "s|^User=.*|User=$USER|" /etc/systemd/system/delta-pulse.service
sudo systemctl daemon-reload
sudo systemctl enable --now delta-pulse

# 查看
systemctl status delta-pulse
journalctl -u delta-pulse -n 30 --no-pager
tail -f logs/delta_pulse.log

# 停止 / 重启（停止时会等待当前周期结束并做 WAL checkpoint）
sudo systemctl stop delta-pulse
sudo systemctl restart delta-pulse
```

如果不想用 systemd，也可以用 tmux：`tmux new -s delta 'cd /opt/delta-pulse && .venv/bin/python run.py --config config.json'`，然后 `Ctrl+b d` 脱离。

### 3.4 打包下载数据

采集 48～72 小时后，在服务器上：

```bash
cd /opt/delta-pulse
bash scripts/pack_data.sh           # 生成 dist/delta_pulse_data_<UTC时间>.tar.gz（db + logs + config.json）
bash scripts/pack_data.sh --csv     # 同时导出 CSV 一起打包
```

在本机下载：

```bash
scp ubuntu@<服务器IP>:/opt/delta-pulse/dist/delta_pulse_data_*.tar.gz .
```

也可以不等采集结束，随时打包一份中间结果拿回来预分析（打包过程对运行中的采集进程安全）。

直接查询 / 导出 CSV：

```bash
.venv/bin/python scripts/export_csv.py --out exports             # 全部表
.venv/bin/python scripts/export_csv.py --tables book_snapshots   # 只导出某张表
sqlite3 data/delta_pulse.db "select coin, count(*), avg(abs(funding)) from funding_snapshots group by coin order by 3 desc limit 20;"
```

---

## 4. 配置项

配置优先级：`config.py` 默认值 < `config.json` < 环境变量（键名前缀 `DP_`，全大写，例如 `DP_POLL_INTERVAL_SEC=30`、`DP_FORCE_WATCH=ETH,xyz:AAPL`、`DP_SIM_SIZES_USD=[500,1000,2000]`）。

| 键 | 默认 | 说明 |
|---|---|---|
| `api_url` | `https://api.hyperliquid.xyz` | Info API 地址 |
| `poll_interval_sec` | 60 | 全市场行情扫描周期（秒），不要小于 20 |
| `hip3_poll_every` | 1 | 每 N 个周期拉一次 HIP-3 dex 行情（主永续始终每周期拉） |
| `perp_dexs_refresh_every` | 10 | 每 N 个周期刷新一次 dex 列表 |
| `dead_dex_recheck_every` | 12 | 无活跃标的的 HIP-3 dex 每 N 周期复查一次（默认约 12 分钟） |
| `baseline_every` | 5 | 非关注标的每 N 个周期写一条费率快照 |
| `funding_threshold` | 0.0005 | 费率关注阈值（小数；0.0005 = 0.05%/h ≈ 1.2%/天） |
| `watch_min_volume_usd` | 5000000 | 有同名现货的永续需满足的 24h 成交额 |
| `force_watch` / `ignore` | `[]` | 强制关注 / 忽略的永续列表（HIP-3 用带前缀全名） |
| `max_book_targets` | 20 | 每个抓盘口周期最多抓多少个永续标的（有现货时再加现货盘口） |
| `book_every` | 1 | 每 N 个周期抓一次盘口 |
| `book_include_spot` | true | 有同名现货时是否同时抓现货盘口 |
| `sim_sizes_usd` | `[500, 1000]` | 模拟买卖的名义价值 |
| `depth_band_pct` | 0.5 | 深度统计区间 mid ±X% |
| `store_levels` | 0 | >0 时把盘口前 N 档原始档位存入 `levels_json`（更占磁盘） |
| `spot_min_volume_usd` | 1000000 | 现货行情快照只记录 24h 成交额 ≥ 此值的交易对（映射到永续的现货对始终记录） |
| `request_timeout_sec` / `max_retries` | 10 / 4 | 单次超时与最大重试次数（指数退避 1s→30s，带抖动） |
| `min_request_gap_ms` | 60 | 两次请求之间的最小间隔 |
| `rate_budget_per_min` | 900 | 每分钟权重预算上限（官方 1200，留余量） |
| `heartbeat_every` | 10 | 每 N 个周期打印心跳 |
| `checkpoint_every_min` | 60 | WAL checkpoint 频率 |
| `db_path` / `log_dir` / `log_level` / `log_backup_days` | — | 存储与日志 |

---

## 5. Hyperliquid 接口字段映射

所有数据来自 `POST /info`，请求体为 JSON。以下字段名已在 2026-12-14 按线上接口核对。

### 5.1 请求与表对应

| 请求 | 用途 | 权重 |
|---|---|---|
| `{"type":"perpDexs"}` | 永续 dex 列表；首项为 `null`（主永续），其余为 HIP-3 dex（`name` 如 `xyz`、`io`、`para`） | 20 |
| `{"type":"metaAndAssetCtxs"}` | 主永续元数据 + 行情，返回 `[meta, assetCtxs]` | 20 |
| `{"type":"metaAndAssetCtxs","dex":"xyz"}` | HIP-3 dex 的元数据 + 行情，格式同上；`universe[i].name` 已自带前缀（如 `xyz:AAPL`） | 20 |
| `{"type":"spotMetaAndAssetCtxs"}` | 现货元数据 + 行情，返回 `[spotMeta, spotAssetCtxs]` | 20 |
| `{"type":"l2Book","coin":"ETH"}` | 永续盘口（20 档），返回 `{coin, time, levels:[bids, asks]}` | 2 |
| `{"type":"l2Book","coin":"xyz:AAPL","dex":"xyz"}` | HIP-3 盘口：`coin` 必须用带前缀全名，不带前缀返回 `null` | 2 |
| `{"type":"l2Book","coin":"@107"}` | 现货盘口：`coin` 必须用现货 universe 的名称（多为 `@N`） | 2 |

### 5.2 `metaAndAssetCtxs` → `funding_snapshots` / `markets`

`meta.universe[i]` 与 `assetCtxs[i]` 按位置一一对应。

| 接口字段 | 表.列 | 说明 |
|---|---|---|
| `universe[i].name` | `coin` | 永续名称 |
| `universe[i].szDecimals` | `markets.sz_decimals` | 数量精度 |
| `universe[i].maxLeverage` | `markets.max_leverage` | |
| `universe[i].onlyIsolated` | `markets.only_isolated` | |
| `universe[i].isDelisted` | `markets.is_delisted` | 已下架标的不写快照、不抓盘口 |
| `assetCtxs[i].funding` | `funding` | **当前小时资金费率**（小数）。Hyperliquid 按小时结算，该值随溢价实时变化；如需结算后的历史真值，可另查 `fundingHistory` 接口 |
| `assetCtxs[i].premium` | `premium` | 溢价（标记价相对预言机价） |
| `assetCtxs[i].oraclePx` | `oracle_px` | 预言机价格 |
| `assetCtxs[i].markPx` | `mark_px` | 标记价格 |
| `assetCtxs[i].midPx` | `mid_px` | 中间价 |
| `assetCtxs[i].dayNtlVlm` | `day_ntl_vlm` | 24h 成交额（USD） |
| `assetCtxs[i].openInterest` | `open_interest` | 持仓量（**币数量**，乘以价格才是名义价值） |
| （脚本计算） | `has_spot` / `watched` | 是否有同名现货 / 是否为关注标的 |

### 5.3 `l2Book` → `book_snapshots`

`levels[0]` 为买单（价格降序），`levels[1]` 为卖单（价格升序），每档 `{px, sz, n}`。

| 表.列 | 计算 |
|---|---|
| `best_bid` / `best_ask` / `mid` | 买一 / 卖一 / 二者均值 |
| `spread_bps` | `(ask - bid) / mid × 10000` |
| `bid_depth` / `ask_depth` | 价格落在 `[mid×(1−band), mid]` / `[mid, mid×(1+band)]` 内的挂单名义价值 Σ(px×sz)，band = `depth_band_pct` |
| `sim_json` | 每个模拟仓位一组：`{"500": {"buy": {...}, "sell": {...}}, "1000": {...}}` |
| ↳ `vwap` | 按顺序吃单直到累计名义价值 ≥ 仓位大小的成交均价 |
| ↳ `slip_vs_mid_bps` | 相对中间价的滑点（正数 = 买贵 / 卖便宜），**包含半个价差** |
| ↳ `slip_vs_best_bps` | 相对最优挂单价的滑点，即真实的冲击成本 |
| ↳ `filled_usd` / `complete` / `levels_used` | 实际成交名义价值 / 是否在 20 档内完全成交 / 用了几档 |

`market = 'perp'` 是永续盘口，`market = 'spot'` 是对应现货盘口（`pair` 列记录实际请求用的名称）。

### 5.4 现货索引转换（`spotMetaAndAssetCtxs`）

```
spotMeta.tokens[k]      = {index, name, szDecimals, weiDecimals, isCanonical, ...}   ← 按 index 建字典
spotMeta.universe[j]    = {name: "@N" 或 "PURR/USDC", tokens: [基础资产index, 计价资产index], isCanonical}
spotAssetCtxs[m]        = {coin: 交易对名称, markPx, midPx, prevDayPx, dayNtlVlm, ...}
```

- 交易对的 `name` 只有极少数规范名（实测仅 `PURR/USDC`），其余都是 `@N`；**`l2Book` 请求必须用这个 `name`**，用 `ETH/USDC` 这类拼接名会返回 `null`。
- `tokens` 是两个整数索引，分别到 `tokens` 里查基础资产和计价资产名称。计价资产不全是 USDC（实测还有 USDH、USDT0、USDE），映射时优先取 USDC。
- `spotAssetCtxs` 的条目数远多于 `universe`（实测 1201 vs 361，含已下架交易对），**必须按 `ctx.coin == universe.name` 匹配，不能按位置对齐**。
- 同名匹配只对主永续做（HIP-3 标的没有现货）。另外两类“看起来像”但**不是同一资产**的情况只记在 `markets.spot_alias` 作提示：现货 `U`+币名 是单位包装代币（UBTC、UETH、USOL…），并单独标记 `wrapped_spot_candidate=1`，便于与普通无配对标的分组分析；永续 `k`+币名 是 1000 倍合约（kPEPE…）。这类候选不作为严格现货对冲配对。
- 费率快照中关注标的每周期记录，非关注标的按 `baseline_every` 稀疏记录（默认每 5 周期一次）。横向对比和费率变化率分析应按时间窗口对齐，不能将缺失周期当作零费率或连续采样。

### 5.5 限频注意事项

- 官方限制：每个 IP 每分钟 1200 权重。`l2Book`、`allMids`、`clearinghouseState`、`orderStatus`、`spotClearinghouseState`、`exchangeStatus` 权重 2，`userRole` 权重 60，**其余所有 info 请求权重 20**（包括 `metaAndAssetCtxs`、`spotMetaAndAssetCtxs`、`perpDexs`）。
- 因此全市场扫描比抓盘口“贵”：默认配置一个周期约 5 个 meta 请求（100）+ 现货 1 个（20）+ 最多约 40 个 `l2Book`（80）≈ 200 权重，每分钟一个周期远低于预算。
- 客户端用 60 秒滑动窗口控制权重，预算为 `rate_budget_per_min`（默认 900）。预算不足时请求被跳过并计入“限速跳过”，该周期复用缓存，不会堆积请求。
- 收到 HTTP 429 时会按 `Retry-After`（没有则指数退避）暂停整个客户端，并清空窗口。
- 若把 `poll_interval_sec` 调到 20 秒以下，或 HIP-3 dex 数量增加，建议把 `hip3_poll_every` 调到 2～3，或降低 `max_book_targets`。启动日志会给出提示。
- `perpDexs` 里仍会列出已全部下架的 dex，脚本按 `dead_dex_recheck_every` 复查，默认每 12 周期一次。

---

## 6. 调参建议

- **脉冲频率统计**：如果希望更细的时间分辨率，把 `poll_interval_sec` 降到 30，同时把 `hip3_poll_every` 设为 2，权重消耗基本不变。非关注标的的基线密度由 `baseline_every` 控制。
- **阈值**：`funding_threshold` 决定“什么算脉冲”以及盘口抓取优先级。想覆盖更多标的可降到 0.0002（0.02%/h），想只看极端行情可升到 0.001（0.1%/h ≈ 2.4%/天）。
- **滑点**：`sim_sizes_usd` 可以放多个值，如 `[500, 1000, 2000]`；`store_levels` 设为 10 可保留前 10 档原始挂单，便于事后用不同的吃单方式重算。
- **现货对冲评估**：`watch_min_volume_usd` 决定“有现货且活跃”的永续是否纳入关注。实测同名现货 + 永续的标的很少（主永续 179 个活跃标的中约 8 个，如 HYPE、PURR、TRUMP），且其中不少现货对 24h 成交额接近 0、盘口为空，务必结合 `spot_snapshots.day_ntl_vlm` 和现货 `book_snapshots` 一起判断是否真的可对冲。
- **磁盘估算**（默认配置）：费率快照约 10 MB/天，盘口快照约 15～20 MB/天，现货行情约 1 MB/天；72 小时合计约 100 MB 左右。心跳会打印当前库大小，便于监控。

---

## 7. 数据分析时的注意事项

- `funding` 是**按小时计的费率**，年化/日化需自行换算；`funding_events` 里 `end_ts` 为空表示采集结束时事件仍在进行；进程启动时已在阈值内的标的会以启动时刻作为事件开始，真实开始时间可能更早。
- HIP-3 市场有各自的交易时段（如美股、外汇），盘口在休市时段可能极薄，滑点统计应按小时分段看。
- `open_interest` 是币数量，不是名义价值。
- 日志与数据库时间戳均为 UTC（毫秒），与泰国的 UTC+7 相差 7 小时。

### 长期资金费研究

默认研究名单为 HYPE、BTC、ETH、SOL。配置 `study_spot_bases` 将永续名称映射到现货基础资产名称，默认分别为 HYPE、UBTC、UETH、USOL；通过 `study_spot_quote` 选择 USDC 交易对。请核对包装资产的兑换关系和数量单位。找不到指定交易对时不抓取该候选盘口。名单中的标的每周期保存行情，按 `book_every` 抓双腿盘口，额外占用常规 `max_book_targets` 以外的名额。`ignore` 仍优先生效。候选现货盘口的 `market` 为 `spot_candidate`，实际交易对写入 `pair`。

采集器通过公开 `fundingHistory` 接口每 `funding_history_every_sec` 秒刷新名单中的历史费率，默认 3600 秒。首次回溯 `funding_history_initial_hours` 小时，默认 168 小时。记录写入 `funding_history`，包含结算时间、费率和溢价。历史费率请求每 20 条返回记录另计权重。现有数据库启动时会自动建表。

运行分析

```bash
.venv/bin/python scripts/analyze_carry.py --db data/delta_pulse.db
.venv/bin/python scripts/analyze_carry.py --db data/delta_pulse.db --notional 1000 --fee-bps 23 --slippage-bps 5
```

脚本统计连续 24、48、72 个小时结算的空永续资金费，扣除按单腿名义价值计算的往返假设成本。盘口汇总显示两腿完整成交的样本数和单次入场滑点中位数。若窗口两端各有两分钟内的双腿盘口，还会给出按中价和等数量估算的基差损益。窗口相互重叠，资金费按固定名义金额估算，未计入保证金占用、借贷、强平风险及实际成交。默认手续费假设需按账户费率调整，滑点参数默认 0，须自行填写。历史费率不能补回过去未采集的盘口。

### Binance 现货与 Hyperliquid 永续

默认每周期同时采集 BTC、ETH、SOL 的 Hyperliquid 永续与 Binance USDC 现货盘口。通过 `binance_spot_symbols` 修改映射，空对象关闭跨平台采集。启动后用 Binance `exchangeInfo` 核对基础资产、计价资产和交易状态，盘口来自公开 `depth` 接口。无需 API 密钥。接口访问取决于服务器所在地区和 Binance 的服务可用性，失败会记录日志并稍后重试。

跨平台数据存入 `external_spot_books`，用 `ts, dex, coin` 关联 `book_snapshots` 的永续行。两边观测时间差超过 `cross_max_lag_sec`（默认 15 秒）的样本不会保存。Binance REST 深度响应没有交易所时间戳，现货观测时间取请求起止时间的中点，实际盘口可能有延迟。

运行七天可使用

```bash
cd ~/delta-pulse
git pull --ff-only origin main
mkdir -p logs data
nohup .venv/bin/python -u run.py --config config.json --duration 604800 >> logs/stdout.log 2>&1 &
echo $!
```

启动前停止旧采集进程。已有配置未设置新参数时使用默认值。日志心跳中的“跨平台盘口累计”和最新时间用于确认数据持续写入。七天后进程自动退出，运行时间以周期边界为准。

```bash
.venv/bin/python scripts/analyze_cross.py --db data/delta_pulse.db
.venv/bin/python scripts/analyze_cross.py --db data/delta_pulse.db --notional 1000 --perp-fee-bps 4.5 --spot-fee-bps 10 --slippage-bps 5
bash scripts/pack_data.sh
```

费用参数为单次成交的 bps，默认值仅供估算。分析分别报告资金费窗口、四腿即时滑点和有边界盘口的基差估算。滑点需通过参数计入净额。两边价格按 USD 和 USDC 近似等值，窗口重叠且资金费按固定名义价值估算。资金费历史可以回溯，跨平台盘口需从新版启动后积累。
