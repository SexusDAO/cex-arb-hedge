"""Bybit v5 线性永续真实下单客户端。IOC 市价单，成交结果需回查一次订单。"""
from __future__ import annotations

import hashlib
import hmac
import json
import time

import requests

from executor.clients.base import InstrumentRules, LiveClientUnavailable, OrderResult, TradingClient


class BybitClient(TradingClient):
    name = "bybit"
    live = True
    live_tested = False
    BASE = "https://api.bybit.com"
    RECV_WINDOW = "5000"

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None, timeout: float = 5.0) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("bybit: 缺少 API Key/Secret（BYBIT_API_KEY / BYBIT_API_SECRET）")
        self.api_key = api_key
        self.api_secret = api_secret
        self.proxies = proxies
        self.timeout = timeout
        self.session = requests.Session()
        self._rules: dict[str, InstrumentRules] = {}
        self._offset = 0.0
        self._sync_time()

    def _sync_time(self) -> None:
        try:
            r = self.session.get(f"{self.BASE}/v5/market/time", proxies=self.proxies, timeout=self.timeout)
            self._offset = int(r.json()["time"]) / 1000.0 - time.time()
        except Exception:  # noqa: BLE001
            self._offset = 0.0

    def _sign(self, ts_ms: str, payload: str) -> str:
        raw = f"{ts_ms}{self.api_key}{self.RECV_WINDOW}{payload}"
        return hmac.new(self.api_secret.encode(), raw.encode(), hashlib.sha256).hexdigest()

    def _call(self, method: str, path: str, params: dict | None = None) -> dict:
        ts = str(int((time.time() + self._offset) * 1000))
        params = params or {}
        if method.upper() == "GET":
            qs = "&".join(f"{k}={v}" for k, v in params.items())
            sign = self._sign(ts, qs)
            url = f"{self.BASE}{path}" + (f"?{qs}" if qs else "")
            body = None
        else:
            body = json.dumps(params, separators=(",", ":"))
            sign = self._sign(ts, body)
            url = f"{self.BASE}{path}"
        headers = {
            "X-BAPI-API-KEY": self.api_key,
            "X-BAPI-TIMESTAMP": ts,
            "X-BAPI-RECV-WINDOW": self.RECV_WINDOW,
            "X-BAPI-SIGN": sign,
            "Content-Type": "application/json",
        }
        resp = self.session.request(method, url, data=body, headers=headers,
                                    proxies=self.proxies, timeout=self.timeout)
        payload = resp.json()
        if str(payload.get("retCode")) != "0":
            raise LiveClientUnavailable(f"bybit {path} retCode={payload.get('retCode')} {payload.get('retMsg')}")
        return payload.get("result") or {}

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        res = self._call("GET", "/v5/market/instruments-info", {"category": "linear", "symbol": symbol})
        for item in res.get("list", []):
            lot = item.get("lotSizeFilter", {})
            self._rules[item["symbol"]] = InstrumentRules(
                symbol=item["symbol"],
                qty_step=float(lot.get("qtyStep") or 0),
                min_qty=float(lot.get("minOrderQty") or 0),
                min_notional=float(lot.get("minNotionalValue") or 0),
                price_tick=float((item.get("priceFilter") or {}).get("tickSize") or 0),
            )
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"bybit: 找不到合约 {symbol}")
        return self._rules[symbol]

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:
        t0 = time.perf_counter()
        try:
            res = self._call("POST", "/v5/order/create", {
                "category": "linear",
                "symbol": symbol,
                "side": side.upper(),
                "orderType": "Market",
                "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
                "timeInForce": "Ioc",
                "reduceOnly": bool(reduce_only),
            })
            order_id = str(res.get("orderId", ""))
            detail = self._call("GET", "/v5/order/realtime",
                                {"category": "linear", "symbol": symbol, "orderId": order_id})
            od = (detail.get("list") or [{}])[0]
            filled = float(od.get("cumExecQty") or 0)
            avg = float(od.get("avgPrice") or 0)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"未成交 status={od.get('orderStatus')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, raw=od, ts=time.time())

    def position_qty(self, symbol: str) -> float:
        res = self._call("GET", "/v5/position/list", {"category": "linear", "symbol": symbol})
        rows = res.get("list") or []
        return sum(float(r.get("size") or 0) for r in rows)
