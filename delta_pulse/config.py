"""配置加载。优先级：内置默认值 < config.json < 环境变量（DP_ + 键名大写）。

所有可调参数都集中在 DEFAULTS 中，含义见注释；config.json 使用同名键。
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

log = logging.getLogger("delta_pulse.config")

ENV_PREFIX = "DP_"

DEFAULTS: dict[str, Any] = {
    # ---------- 接口 ----------
    "api_url": "https://api.hyperliquid.xyz",
    "request_timeout_sec": 10,      # 单次请求超时（秒）
    "max_retries": 4,               # 超时 / 5xx / 429 的最大重试次数（指数退避）
    "min_request_gap_ms": 60,       # 任意两次请求之间的最小间隔，避免突发
    # Hyperliquid 限制：每个 IP 1200 权重 / 分钟。l2Book 权重 2，其余 info（metaAndAssetCtxs、
    # spotMetaAndAssetCtxs、perpDexs 等）权重 20。这里留出安全余量，客户端按滑动窗口限速。
    "rate_budget_per_min": 900,

    # ---------- 调度 ----------
    "poll_interval_sec": 60,        # 全市场行情扫描周期（秒）
    "hip3_poll_every": 1,           # 每 N 个周期拉取一次 HIP-3 市场（1 = 每周期）
    "perp_dexs_refresh_every": 10,  # 每 N 个周期刷新一次 perpDexs 列表（HIP-3 dex 增减很少见）
    "dead_dex_recheck_every": 12,  # 空/全下架 HIP-3 dex 每 12 周期复查（默认约 12 分钟）
    "baseline_every": 5,            # 非关注标的每 N 个周期落一条完整费率快照（关注标的每周期都落）
    "heartbeat_every": 10,          # 每 N 个周期打印一次心跳
    "checkpoint_every_min": 60,     # 每 N 分钟执行一次 WAL checkpoint，控制 -wal 文件体积

    # ---------- 关注规则 ----------
    # 当前小时资金费率绝对值 >= 该值即视为“脉冲/关注”标的（0.0005 = 0.05%/小时 ≈ 1.2%/天）
    "funding_threshold": 0.0005,
    # 有同名现货配对且 24h 成交额 >= 该值（USD）的永续也纳入关注（用于评估现货对冲可行性）
    "watch_min_volume_usd": 5_000_000,
    # 强制关注的永续列表（主永续写币名，HIP-3 写带前缀的全名），例如 ["ETH", "xyz:AAPL"]
    "force_watch": [],
    # 忽略列表（同样格式），例如 ["XYZ100", "xyz:XYZ100"]
    "ignore": [],

    # 长期资金费研究，映射须核对资产身份及单位。空对象关闭此研究名单。
    "study_spot_bases": {"HYPE": "HYPE", "BTC": "UBTC", "ETH": "UETH", "SOL": "USOL"},
    "study_spot_quote": "USDC",
    "funding_history_every_sec": 3600,
    "funding_history_initial_hours": 168,
    # Binance 公开现货与 HL 永续的显式映射，默认统一以 USDC 计价。
    "binance_spot_symbols": {"BTC": "BTCUSDC", "ETH": "ETHUSDC", "SOL": "SOLUSDC"},
    "binance_api_url": "https://api.binance.com",
    "binance_quote": "USDC",
    "cross_max_lag_sec": 15,

    # HIP-3 短时价格偏离研究
    "hip3_coins": ["xyz:NVDA", "xyz:TSLA", "xyz:SP500", "xyz:GOLD", "xyz:CL"],
    "hip3_db_path": "data/hip3_research.db",
    "hip3_context_interval_sec": 15,
    "hip3_book_min_interval_sec": 1.0,
    "hip3_ws_url": "wss://api.hyperliquid.xyz/ws",

    # Binance 永续资金费差及到期合约基差研究
    "carry_bases": ["BTC", "ETH", "SOL"],
    "carry_spread_db_path": "data/carry_spread.db",
    "binance_futures_url": "https://fapi.binance.com",
    "carry_poll_sec": 60,
    "carry_history_every_sec": 3600,

    # ---------- 盘口 / 滑点模拟 ----------
    "max_book_targets": 20,         # 每个抓盘口周期最多抓多少个永续标的（按 |费率| 降序）
    "book_every": 1,                # 每 N 个周期抓一次盘口
    "book_include_spot": True,      # 标的有同名现货时，是否同时抓现货盘口
    "sim_sizes_usd": [500, 1000],   # 模拟买卖的名义价值（USD）
    "depth_band_pct": 0.5,          # 统计 mid ±X% 区间内的挂单深度
    "store_levels": 0,              # >0 时把盘口前 N 档原始档位以 JSON 存入 book_snapshots.levels（更占磁盘）
    "spot_min_volume_usd": 1_000_000,  # 现货行情快照只记录 24h 成交额 >= 该值的交易对（被映射到永续的现货对始终记录）

    # ---------- 存储 / 日志 ----------
    "db_path": "data/delta_pulse.db",
    "log_dir": "logs",
    "log_level": "INFO",
    "log_backup_days": 14,
}


def _coerce(raw: str, sample: Any) -> Any:
    raw = raw.strip()
    if isinstance(sample, dict):
        return json.loads(raw)
    if isinstance(sample, bool):
        return raw.lower() in ("1", "true", "yes", "on")
    if isinstance(sample, int):
        return int(raw)
    if isinstance(sample, float):
        return float(raw)
    if isinstance(sample, list):
        if raw.startswith("["):
            return json.loads(raw)
        return [x.strip() for x in raw.split(",") if x.strip()]
    return raw


class Config:
    """把 DEFAULTS / JSON / 环境变量合并为属性对象，例如 cfg.poll_interval_sec。"""

    def __init__(self, data: dict[str, Any], source: str):
        self._data = data
        self.source = source
        self._validate()

    def __getattr__(self, name: str) -> Any:
        try:
            return self._data[name]
        except KeyError as exc:
            raise AttributeError(name) from exc

    def _validate(self) -> None:
        d = self._data
        if d["poll_interval_sec"] < 5:
            raise ValueError("poll_interval_sec 不能小于 5 秒（限频风险）")
        if d["poll_interval_sec"] < 20 and d["hip3_poll_every"] == 1:
            log.warning(
                "poll_interval_sec=%.0f 且每周期拉取全部 HIP-3 dex，meta 请求权重消耗很快，"
                "可能触发限频；建议加大 poll_interval_sec 或 hip3_poll_every",
                d["poll_interval_sec"],
            )
        if not d["sim_sizes_usd"] or any(float(s) <= 0 for s in d["sim_sizes_usd"]):
            raise ValueError("sim_sizes_usd 必须是非空正数列表")
        if d["funding_threshold"] <= 0:
            raise ValueError("funding_threshold 必须大于 0")
        if not isinstance(d["study_spot_bases"], dict) or any(
            not isinstance(k, str) or not k or not isinstance(v, str) or not v
            for k, v in d["study_spot_bases"].items()
        ):
            raise ValueError("study_spot_bases 必须是永续名称到现货基础资产名称的映射")
        if d["funding_history_every_sec"] < 60 or d["funding_history_initial_hours"] < 1:
            raise ValueError("历史费率间隔至少 60 秒，初始回溯至少 1 小时")
        if not isinstance(d["binance_spot_symbols"], dict) or any(
            not isinstance(k, str) or not k or not isinstance(v, str) or not v
            for k, v in d["binance_spot_symbols"].items()
        ):
            raise ValueError("binance_spot_symbols 必须是永续名称到 Binance 现货交易对的映射")
        if d["cross_max_lag_sec"] <= 0:
            raise ValueError("cross_max_lag_sec 必须大于 0")
        if d["binance_quote"] != "USDC":
            raise ValueError("当前跨平台基差计算仅支持 USDC 计价")
        if not isinstance(d["hip3_coins"], list) or any(
            not isinstance(c, str) or ":" not in c for c in d["hip3_coins"]
        ):
            raise ValueError("hip3_coins 必须是带 dex 前缀的合约名称列表")
        if d["hip3_context_interval_sec"] < 5 or d["hip3_book_min_interval_sec"] <= 0:
            raise ValueError("HIP-3 行情间隔须至少 5 秒，盘口间隔须大于 0")
        if not isinstance(d["carry_bases"], list) or any(
            not isinstance(c, str) or not c.isalnum() for c in d["carry_bases"]
        ):
            raise ValueError("carry_bases 必须是资产名称列表")
        if d["carry_poll_sec"] < 30 or d["carry_history_every_sec"] < 60:
            raise ValueError("资金费差采样间隔至少 30 秒，历史刷新至少 60 秒")

    def to_dict(self) -> dict[str, Any]:
        return dict(self._data)

    @classmethod
    def load(cls, path: str | None = None) -> "Config":
        data = dict(DEFAULTS)
        source = "defaults"

        path = path or os.environ.get(ENV_PREFIX + "CONFIG")
        if path:
            if not os.path.exists(path):
                raise FileNotFoundError(f"配置文件不存在: {path}")
            with open(path, "r", encoding="utf-8") as fh:
                user = json.load(fh)
            unknown = sorted(set(user) - set(DEFAULTS))
            if unknown:
                log.warning("配置文件包含未知键，已忽略: %s", ", ".join(unknown))
            data.update({k: v for k, v in user.items() if k in DEFAULTS})
            source = path

        # 环境变量覆盖，例如 DP_POLL_INTERVAL_SEC=30、DP_FORCE_WATCH=ETH,xyz:AAPL
        for key, sample in DEFAULTS.items():
            raw = os.environ.get(ENV_PREFIX + key.upper())
            if raw is not None:
                try:
                    data[key] = _coerce(raw, sample)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"环境变量 {ENV_PREFIX}{key.upper()}={raw!r} 解析失败: {exc}") from exc

        return cls(data, source)
