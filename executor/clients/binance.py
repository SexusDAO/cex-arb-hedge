"""Binance USDⓈ-M 永续真实下单客户端（MARKET 单本身就是 IOC 语义）。

注意：默认 DRY_RUN，只有在 .env 里 DRY_RUN=false 且配好密钥时才会走到这里。
live_tested=False 表示尚未用真实账户跑通小额验证，第一次务必 $20 级别试单。
"""
from __future__ import annotations

import hashlib
import hmac
import time
from urllib.parse import urlencode

import requests

from executor.clients.base import BUY, InstrumentRules, LiveClientUnavailable, OrderResult, TradingClient


class BinanceClient(TradingClient):
    name = "binance"
    live = True
    live_tested = False
    BASE = "https://fapi.binance.com"

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None,
                 timeout: float = 5.0, recv_window: int = 5000) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("binance: 缺少 API Key/Secret（.env 里 BINANCE_API_KEY / BINANCE_API_SECRET）")
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.proxies = proxies
        self.timeout = timeout
        self.recv_window = recv_window
        self.session = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": api_key})
        self._rules: dict[str, InstrumentRules] = {}
        self._offset = 0.0
        self._sync_time()

    # ---------------- 基础 ----------------
    def _sync_time(self) -> None:
        try:
            r = self.session.get(f"{self.BASE}/fapi/v1/time", proxies=self.proxies, timeout=self.timeout)
            self._offset = r.json()["serverTime"] / 1000.0 - time.time()
        except Exception:  # noqa: BLE001
            self._offset = 0.0

    def _request(self, method: str, path: str, params: dict, signed: bool) -> dict:
        params = dict(params)
        if signed:
            params["timestamp"] = int((time.time() + self._offset) * 1000)
            params["recvWindow"] = self.recv_window
            qs = urlencode(params)
            sig = hmac.new(self.api_secret, qs.encode(), hashlib.sha256).hexdigest()
            qs = f"{qs}&signature={sig}"
            url = f"{self.BASE}{path}?{qs}"
            data = None
        else:
            url = f"{self.BASE}{path}"
            data = params
        resp = self.session.request(method, url, data=data if signed else None,
                                    params=None if signed else params,
                                    proxies=self.proxies, timeout=self.timeout)
        try:
            payload = resp.json()
        except ValueError:
            raise LiveClientUnavailable(f"binance {path} 非 JSON 响应: {resp.text[:120]}") from None
        if resp.status_code >= 400:
            raise LiveClientUnavailable(f"binance {path} HTTP {resp.status_code}: {payload.get('msg', payload)}")
        return payload

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        data = self._request("GET", "/fapi/v1/exchangeInfo", {}, signed=False)
        for s in data.get("symbols", []):
            filters = {f["filterType"]: f for f in s.get("filters", [])}
            lot = filters.get("LOT_SIZE", {})
            market_lot = filters.get("MARKET_LOT_SIZE", {})
            notional = filters.get("MIN_NOTIONAL", {})
            rules = InstrumentRules(
                symbol=s["symbol"],
                qty_step=float(market_lot.get("stepSize") or lot.get("stepSize") or 0) or 0.0,
                min_qty=float(lot.get("minQty") or 0) or 0.0,
                min_notional=float(notional.get("notional") or 0) or 0.0,
                price_tick=float(filters.get("PRICE_FILTER", {}).get("tickSize") or 0) or 0.0,
            )
            self._rules[s["symbol"]] = rules
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"binance: 找不到合约 {symbol}")
        return self._rules[symbol]

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:
        t0 = time.perf_counter()
        try:
            data = self._request("POST", "/fapi/v1/order", {
                "symbol": symbol,
                "side": side.upper(),
                "type": "MARKET",
                "quantity": f"{qty:.8f}".rstrip("0").rstrip("."),
                "newOrderRespType": "RESULT",
                "reduceOnly": "true" if reduce_only else "false",
            }, signed=True)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, ts=time.time())
        filled = float(data.get("executedQty") or 0)
        avg = float(data.get("avgPrice") or 0) or (
            float(data.get("cumQuote") or 0) / filled if filled else 0.0
        )
        ok = filled > 0
        return OrderResult(ok=ok, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=str(data.get("orderId", "")),
                           error="" if ok else f"未成交 status={data.get('status')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, raw=data, ts=time.time())

    def position_qty(self, symbol: str) -> float:
        data = self._request("GET", "/fapi/v2/positionRisk", {"symbol": symbol}, signed=True)
        rows = data if isinstance(data, list) else [data]
        return sum(float(r.get("positionAmt") or 0) for r in rows)
