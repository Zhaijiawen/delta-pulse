"""Hyperliquid Info API 只读客户端：超时、指数退避重试、按权重的滑动窗口限速。

只使用 POST /info。任何请求最终失败都返回 None 并计入统计，绝不抛异常，保证守护进程不退出。
"""

from __future__ import annotations

import logging
import random
import time
from collections import deque
from typing import Any

import httpx

log = logging.getLogger("delta_pulse.client")

WINDOW_SEC = 60.0


class HLClient:
    # 官方文档（Rate limits）：每个 IP 每分钟 1200 权重。
    #   l2Book / allMids / clearinghouseState / orderStatus / spotClearinghouseState / exchangeStatus = 2
    #   userRole = 60
    #   其余所有 info 请求 = 20
    LIGHT_TYPES = {"l2Book", "allMids", "clearinghouseState", "orderStatus", "spotClearinghouseState", "exchangeStatus"}
    HEAVY_TYPES = {"userRole"}

    def __init__(self, api_url: str, timeout: float, max_retries: int, min_gap_ms: int, budget_per_min: int):
        self.max_retries = max_retries
        self.min_gap = min_gap_ms / 1000.0
        self.budget = float(budget_per_min)
        self._client = httpx.Client(
            base_url=api_url.rstrip("/"),
            timeout=httpx.Timeout(timeout),
            headers={"Content-Type": "application/json", "User-Agent": "delta-pulse/0.1 (+read-only research)"},
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=4),
        )
        self._window: deque[tuple[float, float]] = deque()  # (时间戳, 权重)
        self._last_sent = 0.0
        self._blocked_until = 0.0
        self.stats = {"requests": 0, "ok": 0, "errors": 0, "retries": 0, "rate_deferred": 0, "weight_used": 0}

    # ------------------------------------------------------------------ 限速
    @classmethod
    def weight_of(cls, req_type: str) -> int:
        if req_type in cls.LIGHT_TYPES:
            return 2
        if req_type in cls.HEAVY_TYPES:
            return 60
        return 20

    def _trim_window(self, now: float) -> None:
        while self._window and now - self._window[0][0] >= WINDOW_SEC:
            self._window.popleft()

    def _acquire(self, weight: float) -> bool:
        """滑动窗口内权重不足时返回 False（由调用方决定跳过或复用缓存）。"""
        now = time.monotonic()
        if now < self._blocked_until:
            return False
        self._trim_window(now)
        if sum(w for _, w in self._window) + weight > self.budget:
            return False
        self._window.append((now, weight))
        return True

    def _throttle(self) -> None:
        gap = self._last_sent + self.min_gap - time.monotonic()
        if gap > 0:
            time.sleep(gap)
        self._last_sent = time.monotonic()

    def seconds_until_budget(self, weight: float) -> float:
        """估算距离窗口释放出足够权重大约还需多少秒（用于日志）。"""
        now = time.monotonic()
        if now < self._blocked_until:
            return self._blocked_until - now
        used = sum(w for _, w in self._window)
        if used + weight <= self.budget:
            return 0.0
        remaining = used
        for ts, w in self._window:
            remaining -= w
            if remaining + weight <= self.budget:
                return max(0.0, ts + WINDOW_SEC - now)
        return WINDOW_SEC

    def close(self) -> None:
        self._client.close()

    # ------------------------------------------------------------------ 请求
    def info(self, payload: dict[str, Any]) -> Any:
        """发送 info 请求。成功返回解析后的 JSON（可能是 None，代表交易所无数据），失败返回 None。"""
        req_type = str(payload.get("type"))
        weight = self.weight_of(req_type)
        if not self._acquire(weight):
            self.stats["rate_deferred"] += 1
            log.debug("限速预算不足，跳过请求 type=%s payload=%s（约 %.0fs 后可恢复）",
                      req_type, payload, self.seconds_until_budget(weight))
            return None

        delay = 1.0
        for attempt in range(self.max_retries + 1):
            self._throttle()
            self.stats["requests"] += 1
            try:
                resp = self._client.post("/info", json=payload)
            except httpx.TimeoutException:
                err = "超时"
            except httpx.TransportError as exc:
                err = f"网络错误 {type(exc).__name__}: {exc}"
            else:
                if resp.status_code == 200:
                    self.stats["ok"] += 1
                    self.stats["weight_used"] += weight
                    try:
                        data = resp.json()
                        if req_type == "fundingHistory" and isinstance(data, list):
                            extra = (len(data) + 19) // 20
                            self._window.append((time.monotonic(), extra))
                            self.stats["weight_used"] += extra
                        return data
                    except ValueError:
                        log.error("响应不是合法 JSON type=%s body=%r", req_type, resp.text[:200])
                        return None
                if resp.status_code == 429:
                    retry_after = resp.headers.get("Retry-After")
                    try:
                        wait = float(retry_after) if retry_after else None
                    except ValueError:
                        wait = None
                    wait = wait or delay
                    self._blocked_until = time.monotonic() + wait
                    self._window.clear()
                    err = f"HTTP 429 限频，暂停 {wait:.1f}s"
                elif resp.status_code >= 500:
                    err = f"HTTP {resp.status_code} 服务端错误"
                else:
                    self.stats["errors"] += 1
                    log.error("请求被拒绝（不重试）type=%s payload=%s HTTP %s body=%s",
                              req_type, payload, resp.status_code, resp.text[:200])
                    return None

            if attempt < self.max_retries:
                self.stats["retries"] += 1
                delay = min(delay * 2, 30.0) * (1 + random.random() * 0.3)
                log.warning("%s，第 %d/%d 次重试 type=%s payload=%s（%.1fs 后）",
                            err, attempt + 1, self.max_retries, req_type, payload, delay)
                time.sleep(delay)

        self.stats["errors"] += 1
        log.error("请求最终失败 type=%s payload=%s: %s", req_type, payload, err)
        return None
