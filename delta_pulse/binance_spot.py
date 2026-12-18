"""Binance 公开现货行情客户端，仅访问 exchangeInfo 和 depth。"""

from __future__ import annotations

import logging
import time
from typing import Any

import httpx

log = logging.getLogger("delta_pulse.binance")


class BinanceSpot:
    def __init__(self, url: str, timeout: float, symbols: dict[str, str], quote: str):
        self.symbols, self.quote = symbols, quote
        self.http = httpx.Client(base_url=url.rstrip("/"), timeout=timeout)
        self.valid: dict[str, str] = {}
        self.refresh_at = 0.0
        self.blocked_until = 0.0

    def close(self) -> None:
        self.http.close()

    def _get(self, path: str, params: dict[str, Any]) -> Any:
        if time.monotonic() < self.blocked_until:
            return None
        try:
            response = self.http.get(path, params=params)
            if response.status_code in (418, 429):
                try:
                    delay = max(60, float(response.headers.get("Retry-After", "60")))
                except ValueError:
                    delay = 60
                self.blocked_until = time.monotonic() + delay
                log.warning("Binance 限频 HTTP %s，暂停 %.0f 秒", response.status_code, delay)
                return None
            response.raise_for_status()
            return response.json()
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            if status >= 500:
                self.blocked_until = time.monotonic() + 30
            log.warning("Binance %s HTTP %s: %s", path, status, exc.response.text[:300])
            return None
        except (httpx.HTTPError, ValueError) as exc:
            self.blocked_until = time.monotonic() + 30
            log.warning("Binance 公共行情请求失败 %s，30 秒后重试", exc)
            return None

    def refresh(self) -> None:
        if not self.symbols or time.monotonic() < self.refresh_at:
            return
        markets = {}
        for symbol in sorted(set(self.symbols.values())):
            data = self._get("/api/v3/exchangeInfo", {"symbol": symbol})
            if isinstance(data, dict) and isinstance(data.get("symbols"), list):
                markets.update({s.get("symbol"): s for s in data["symbols"] if isinstance(s, dict)})
        self.valid = {}
        for coin, symbol in self.symbols.items():
            m = markets.get(symbol, {})
            if (m.get("status") == "TRADING" and m.get("baseAsset") == coin
                    and m.get("quoteAsset") == self.quote and m.get("isSpotTradingAllowed", True)):
                self.valid[coin] = symbol
            else:
                log.warning("Binance 现货映射未通过核对 %s -> %s", coin, symbol)
        self.refresh_at = time.monotonic() + (3600 if len(self.valid) == len(self.symbols) else 60)

    def book(self, coin: str) -> tuple[str, int, dict] | None:
        self.refresh()
        symbol = self.valid.get(coin)
        if not symbol:
            return None
        start = time.time()
        data = self._get("/api/v3/depth", {"symbol": symbol, "limit": 100})
        observed = int((start + time.time()) * 500)
        if not isinstance(data, dict):
            return None
        try:
            levels = [[{"px": px, "sz": sz} for px, sz in data[side]] for side in ("bids", "asks")]
            if not all(levels):
                return None
        except (KeyError, TypeError, ValueError):
            log.warning("Binance 盘口格式异常 %s", symbol)
            return None
        return symbol, observed, {"levels": levels}
